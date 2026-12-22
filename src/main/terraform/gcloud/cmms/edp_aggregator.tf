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

variable "vid_intermediate_cleanup" {
  description = "Optional schedule and work limits for VID intermediate cleanup. Null disables the schedule and write permissions."
  type = object({
    schedule   = string
    mode       = optional(string, "report")
    grace_days = optional(number, 7)
    page_size  = optional(number, 100)
    max_pages  = optional(number, 16)
    seconds    = optional(number, 60)
  })
  default = null
}

locals {
  edpa_operator_dashboard_template_names = var.edpa_operator_dashboards_enabled ? toset([
    "edpa_overview",
    "edpa_fulfilment",
    "edpa_vid_labelling",
    "edpa_data_availability",
    "edpa_event_group",
    "edpa_infrastructure",
  ]) : toset([])

  edp_secret_mount_paths = {
    edp7 = {
      requisition_fetcher = {
        tls_key     = "/secrets/key/edp7_tls.key"
        tls_pem     = "/secrets/cert/edp7_tls.pem"
        enc_private = "/secrets/private/edp7_enc_private.tink"
      }
      event_group_sync = {
        tls_key = "/secrets/key/edp7_tls.key"
        tls_pem = "/secrets/cert/edp7_tls.pem"
      }
      data_availability_sync = {
        tls_key = "/secrets/key/edp7_tls.key"
        tls_pem = "/secrets/cert/edp7_tls.pem"
      }
    }
    edpa_meta = {
      requisition_fetcher = {
        tls_key     = "/secrets/key-edp2/edpa_meta_tls.key"
        tls_pem     = "/secrets/cert-edp2/edpa_meta_tls.pem"
        enc_private = "/secrets/private-edp2/edpa_meta_enc_private.tink"
      }
      event_group_sync = {
        tls_key = "/secrets/key-edp2/edpa_meta_tls.key"
        tls_pem = "/secrets/cert-edp2/edpa_meta_tls.pem"
      }
      data_availability_sync = {
        tls_key = "/secrets/key_edpa_meta/edpa_meta_tls.key"
        tls_pem = "/secrets/cert_edpa_meta/edpa_meta_tls.pem"
      }
    }
    edpa_video_pub = {
      requisition_fetcher = {
        tls_key     = "/secrets/key-video/edpa_video_pub_tls.key"
        tls_pem     = "/secrets/cert-video/edpa_video_pub_tls.pem"
        enc_private = "/secrets/private-video/edpa_video_pub_enc_private.tink"
      }
      event_group_sync = {
        tls_key = "/secrets/key-video/edpa_video_pub_tls.key"
        tls_pem = "/secrets/cert-video/edpa_video_pub_tls.pem"
      }
      data_availability_sync = {
        tls_key = "/secrets/key-video/edpa_video_pub_tls.key"
        tls_pem = "/secrets/cert-video/edpa_video_pub_tls.pem"
      }
    }
    edpa_retail_pub = {
      requisition_fetcher = {
        tls_key     = "/secrets/key-retail/edpa_retail_pub_tls.key"
        tls_pem     = "/secrets/cert-retail/edpa_retail_pub_tls.pem"
        enc_private = "/secrets/private-retail/edpa_retail_pub_enc_private.tink"
      }
      event_group_sync = {
        tls_key = "/secrets/key-retail/edpa_retail_pub_tls.key"
        tls_pem = "/secrets/cert-retail/edpa_retail_pub_tls.pem"
      }
      data_availability_sync = {
        tls_key = "/secrets/key-retail/edpa_retail_pub_tls.key"
        tls_pem = "/secrets/cert-retail/edpa_retail_pub_tls.pem"
      }
    }
  }

  edp_display_names = keys(local.edp_secret_mount_paths)

  edpa_tee_app_tls_key = {
    secret_id         = "edpa-tee-app-tls-key",
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/edpa_tee_app_tls.key"),
    is_binary_format  = false
  }

  edpa_tee_app_tls_pem = {
    secret_id         = "edpa-tee-app-tls-pem"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/edpa_tee_app_tls.pem"),
    is_binary_format  = false
  }

  data_watcher_tls_key = {
    secret_id         = "edpa-data-watcher-tls-key"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/data_watcher_tls.key"),
    is_binary_format  = false
  }

  data_watcher_tls_pem = {
    secret_id         = "edpa-data-watcher-tls-pem"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/data_watcher_tls.pem"),
    is_binary_format  = false
  }

  data_availability_tls_key = {
    secret_id         = "edpa-data-availability-tls-key"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/data_availability_tls.key"),
    is_binary_format  = false
  }

  data_availability_tls_pem = {
    secret_id         = "edpa-data-availability-tls-pem"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/data_availability_tls.pem"),
    is_binary_format  = false
  }

  requisition_fetcher_tls_key = {
    secret_id         = "edpa-requisition-fetcher-tls-key"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/requisition_fetcher_tls.key"),
    is_binary_format  = false
  }

  requisition_fetcher_tls_pem = {
    secret_id         = "edpa-requisition-fetcher-tls-pem"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/requisition_fetcher_tls.pem"),
    is_binary_format  = false
  }

  secure_computation_root_ca = {
    secret_id         = "securecomputation-root-ca"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/secure_computation_root.pem"),
    is_binary_format  = false
  }

  metadata_storage_root_ca = {
    secret_id         = "edpaggregator-root-ca"
    secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/edp_aggregator_root.pem"),
    is_binary_format  = false
  }

  trusted_root_ca_collection = {
    secret_id         = "trusted-root-ca"
    secret_local_path = var.results_fulfiller_trusted_root_ca_collection_file_path
    is_binary_format  = false
  }

  edps_certs = {
    for edp in local.edp_display_names : edp => {
      cert_der = {
        secret_id         = "${edp}-cert-der"
        secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/${edp}_cs_cert.der")
        is_binary_format  = true
      }
      private_der = {
        secret_id         = "${edp}-private-der"
        secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/${edp}_cs_private.der")
        is_binary_format  = true
      }
      enc_private = {
        secret_id         = "${edp}-enc-private"
        secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/${edp}_enc_private.tink")
        is_binary_format  = true
      }
      tls_key = {
        secret_id         = "${edp}-tls-key"
        secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/${edp}_tls.key")
        is_binary_format  = false
      }
      tls_pem = {
        secret_id         = "${edp}-tls-pem"
        secret_local_path = abspath("${path.root}/../../../k8s/testing/secretfiles/${edp}_tls.pem")
        is_binary_format  = false
      }
    }
  }

  requisition_fetcher_secret_mappings = concat(
    flatten([
      for edp, mount_paths in local.edp_secret_mount_paths : [
        "${mount_paths.requisition_fetcher.tls_key}=${local.edps_certs[edp].tls_key.secret_id}:latest",
        "${mount_paths.requisition_fetcher.tls_pem}=${local.edps_certs[edp].tls_pem.secret_id}:latest",
        "${mount_paths.requisition_fetcher.enc_private}=${local.edps_certs[edp].enc_private.secret_id}:latest",
      ]
    ]),
    [
      "/secrets/ca/kingdom_root.pem=${local.trusted_root_ca_collection.secret_id}:latest",
      "/secrets/cert_requisition_fetcher/requisition_fetcher_tls.pem=${local.requisition_fetcher_tls_pem.secret_id}:latest",
      "/secrets/key_requisition_fetcher/requisition_fetcher_tls.key=${local.requisition_fetcher_tls_key.secret_id}:latest",
      "/secrets/ca/cert_metadata_storage/edp_aggregator_root.pem=${local.metadata_storage_root_ca.secret_id}:latest",
    ]
  )

  event_group_secret_mappings = concat(
    flatten([
      for edp, mount_paths in local.edp_secret_mount_paths : [
        "${mount_paths.event_group_sync.tls_key}=${local.edps_certs[edp].tls_key.secret_id}:latest",
        "${mount_paths.event_group_sync.tls_pem}=${local.edps_certs[edp].tls_pem.secret_id}:latest",
      ]
    ]),
    [
      "/secrets/ca/kingdom_root.pem=${local.trusted_root_ca_collection.secret_id}:latest",
      "/secrets/key-scale/event_group_scale_tls.key=event_group_scale-tls-key:latest",
      "/secrets/cert-scale/event_group_scale_tls.pem=event_group_scale-tls-pem:latest",
      "/secrets/key-control-plane/data_watcher_tls.key=${local.data_watcher_tls_key.secret_id}:latest",
      "/secrets/cert-control-plane/data_watcher_tls.pem=${local.data_watcher_tls_pem.secret_id}:latest",
    ]
  )

  data_availability_secret_mappings = concat(
    flatten([
      for edp, mount_paths in local.edp_secret_mount_paths : [
        "${mount_paths.data_availability_sync.tls_key}=${local.edps_certs[edp].tls_key.secret_id}:latest",
        "${mount_paths.data_availability_sync.tls_pem}=${local.edps_certs[edp].tls_pem.secret_id}:latest",
      ]
    ]),
    [
      "/secrets/ca/kingdom_root.pem=${local.trusted_root_ca_collection.secret_id}:latest",
      "/secrets/cert/data_availability/data_availability_tls.pem=${local.data_availability_tls_pem.secret_id}:latest",
      "/secrets/key/data_availability/data_availability_tls.key=${local.data_availability_tls_key.secret_id}:latest",
      "/secrets/cert-control-plane/edpa_tee_app_tls.pem=${local.edpa_tee_app_tls_pem.secret_id}:latest",
      "/secrets/key-control-plane/edpa_tee_app_tls.key=${local.edpa_tee_app_tls_key.secret_id}:latest",
      "/secrets/ca/metadata_storage/edp_aggregator_root.pem=${local.metadata_storage_root_ca.secret_id}:latest",
    ]
  )

  # Both the ResultsFulfiller arguments and the upload validation manifest consume
  # the same trusted artifact mapping.
  model_bindings = {
    for model_line, population_spec_uri in var.edpa_model_line_population_spec_blob_uris :
    model_line => {
      populationSpecUri  = population_spec_uri
      eventDescriptorUri = var.results_fulfiller_event_proto_descriptor_blob_uri
      eventType          = var.results_fulfiller_event_template_type_name
    }
  }

  requisition_fulfiller_config = {
    queue = {
      subscription_name     = "results-fulfiller-subscription"
      topic_name            = "results-fulfiller-queue"
      ack_deadline_seconds  = 600
      max_delivery_attempts = 5
      minimum_backoff       = "10s"
      maximum_backoff       = "600s"
    }
    worker = {
      instance_template_name      = "requisition-fulfiller-template"
      base_instance_name          = "secure-computation"
      managed_instance_group_name = "results-fulfiller-mig-v2"
      mig_service_account_name    = "results-fulfiller-sa"
      single_instance_assignment  = 1
      min_replicas                = 0
      max_replicas                = 20
      # Using n2d for better Confidential VM availability.
      # Large production workloads may require c4d-standard-32 (124 GB)
      # with hyperdisk-balanced disk (provisioned_iops=5000,
      # provisioned_throughput=1250) and -Xmx96G.
      machine_type                  = "n2d-highmem-8"
      java_tool_options             = "-Xmx48G"
      docker_image                  = "ghcr.io/world-federation-of-advertisers/edp-aggregator/results_fulfiller:${var.image_tag}"
      mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
      app_flags = concat(
        [
          "--edpa-tls-cert-secret-id", "edpa-tee-app-tls-pem",
          "--edpa-tls-cert-file-path", "/tmp/edpa_certs/edpa_tee_app_tls.pem",
          "--edpa-tls-key-secret-id", "edpa-tee-app-tls-key",
          "--edpa-tls-key-file-path", "/tmp/edpa_certs/edpa_tee_app_tls.key",
          "--secure-computation-cert-collection-secret-id", "securecomputation-root-ca",
          "--secure-computation-cert-collection-file-path", "/tmp/edpa_certs/secure_computation_root.pem",
          "--metadata-storage-cert-collection-secret-id", "edpaggregator-root-ca",
          "--metadata-storage-cert-collection-file-path", "/tmp/edpa_certs/edp_aggregator_root.pem",
          "--trusted-cert-collection-secret-id", "trusted-root-ca",
          "--trusted-cert-collection-file-path", "/tmp/edpa_certs/trusted_root.pem",
          "--kingdom-public-api-target", var.kingdom_public_api_target,
          "--secure-computation-public-api-target", var.secure_computation_public_api_target,
          "--metadata-storage-public-api-target", var.metadata_storage_public_api_target,
          "--log-measurement-values=${var.log_measurement_values}",
          "--subscription-id", "results-fulfiller-subscription",
          "--google-project-id", data.google_client_config.default.project,
        ],
        # One --model-line group per model line, each with its own population
        # spec. The event template descriptor is shared by all lines.
        flatten([
          for model_line, binding in local.model_bindings : [
            "--model-line", model_line,
            "--population-spec-file-blob-uri", binding.populationSpecUri,
            "--event-template-descriptor-blob-uri", binding.eventDescriptorUri,
            "--event-template-type-name", binding.eventType,
          ]
        ]),
        [
          "--duchy-id", var.duchy_worker1_id,
          "--duchy-target", var.duchy_worker1_target,
          "--duchy-cert-host", "localhost",
          "--duchy-id", var.duchy_worker2_id,
          "--duchy-target", var.duchy_worker2_target,
          "--duchy-cert-host", "localhost",
          "--duchy-id", var.duchy_aggregator_id,
          "--duchy-target", var.duchy_aggregator_target,
          "--duchy-cert-host", "localhost",
        ]
      )
    }
  }

  requisition_fetcher_scheduler_config = {
    schedule                  = "*/5 * * * *" # Every 5 minutes
    time_zone                 = "UTC"
    name                      = "requisition-fetcher-scheduler"
    scheduler_job_name        = var.requisition_fetcher_scheduler_job_name
    function_url              = "https://${data.google_client_config.default.region}-${data.google_client_config.default.project}.cloudfunctions.net/requisition-fetcher"
    paused                    = !var.requisition_fetcher_enabled
    scheduler_sa_display_name = "Requisition Fetcher Scheduler"
    scheduler_sa_description  = "Service account for Cloud Scheduler to trigger requisition fetcher"
    scheduler_job_description = "Scheduled job to fetch unfulfilled requisitions from the Kingdom"
  }
  data_availability_monitor_scheduler_config = {
    schedule                  = "0 6 * * *"
    time_zone                 = "UTC"
    name                      = "da-monitor-scheduler"
    function_url              = "https://${data.google_client_config.default.region}-${data.google_client_config.default.project}.cloudfunctions.net/data-availability-monitor"
    scheduler_sa_display_name = "Data Availability Monitor Scheduler"
    scheduler_sa_description  = "Service account for Cloud Scheduler to trigger data availability monitor"
    scheduler_job_description = "Scheduled job to monitor data availability for staleness and gaps"
    scheduler_job_name        = "data-availability-monitor"
  }


  data_watcher_config = {
    local_path  = var.data_watcher_config_file_path
    destination = "data-watcher-config.textproto"
  }

  data_watcher_delete_config = {
    local_path  = var.data_availability_cleanup_work_item_dispatch_enabled ? var.data_watcher_delete_work_item_config_file_path : var.data_watcher_delete_config_file_path
    destination = "data-watcher-delete-config.textproto"
  }

  requisition_fetcher_config = {
    local_path  = var.requisition_fetcher_config_file_path
    destination = "requisition-fetcher-config.textproto"
  }

  edps_config = {
    local_path  = var.event_data_provider_configs_file_path
    destination = "event-data-provider-configs.textproto"
  }

  event_group_sync_config = {
    local_path  = var.event_group_sync_config_file_path
    destination = "event-group-sync-config.textproto"
  }

  data_availability_sync_config = {
    local_path  = var.data_availability_sync_config_file_path
    destination = "data-availability-sync-config.textproto"
  }

  data_availability_monitor_config = {
    local_path  = var.data_availability_monitor_config_file_path
    destination = "data-availability-monitor-config.textproto"
  }

  results_fulfiller_event_descriptor = {
    local_path  = var.results_fulfiller_event_proto_descriptor_path
    destination = "results_fulfiller_event_proto_descriptor.pb"
  }

  results_fulfiller_population_spec = {
    local_path  = var.results_fulfiller_population_spec_file_path
    destination = "results-fulfiller-population-spec.textproto"
  }

  vid_labeler_population_spec = {
    local_path  = var.vid_labeler_population_spec_file_path
    destination = "vid-labeler-population-spec.textproto"
  }

  # Keep operator-supplied JVM flags, then apply the fetcher's memory ceilings.
  requisition_fetcher_env_entries = [
    for entry in split(",", var.requisition_fetcher_env_var) : entry
    if !startswith(trimspace(entry), "JAVA_TOOL_OPTIONS=")
  ]
  requisition_fetcher_java_tool_options = join(" ", compact(concat(
    [
      for entry in split(",", var.requisition_fetcher_env_var) : trimprefix(trimspace(entry), "JAVA_TOOL_OPTIONS=")
      if startswith(trimspace(entry), "JAVA_TOOL_OPTIONS=")
    ],
    ["-Xmx2G", "-XX:MaxDirectMemorySize=256M"],
  )))

  cloud_function_configs = {
    data_watcher = {
      function_name   = "data-watcher"
      entry_point     = "org.wfanet.measurement.securecomputation.deploy.gcloud.datawatcher.DataWatcherFunction"
      extra_env_vars  = "${var.data_watcher_env_var},CONFIG_BLOB_KEY=${local.data_watcher_config.destination}"
      secret_mappings = var.data_watcher_secret_mapping
      uber_jar_path   = var.data_watcher_uber_jar_path
    },
    requisition_fetcher = {
      function_name = "requisition-fetcher"
      entry_point   = "org.wfanet.measurement.edpaggregator.deploy.gcloud.requisitionfetcher.RequisitionFetcherFunction"
      extra_env_vars = join(",", compact([
        join(",", local.requisition_fetcher_env_entries),
        "JAVA_TOOL_OPTIONS=${local.requisition_fetcher_java_tool_options}",
        "SECURE_COMPUTATION_CONTROL_PLANE_TARGET=${var.secure_computation_public_api_target}",
        # Below the module's timeout_seconds, so the drain ticker fires before the function dies.
        "FLUSH_INTERVAL=1m",
        # Bounds the fulfiller's heap: it holds one ~360MB frequency vector per unique filter spec,
        # and a group's specs never exceed its requisitions.
        "MAX_REQUISITIONS_PER_GROUP=100",
      ]))
      secret_mappings = join(",", compact([
        join(",", local.requisition_fetcher_secret_mappings),
        "/secrets/secure-computation-ca/secure_computation_root.pem=${local.secure_computation_root_ca.secret_id}:latest",
      ]))
      uber_jar_path = var.requisition_fetcher_uber_jar_path
    },
    event_group_sync = {
      function_name = "event-group-sync"
      entry_point   = "org.wfanet.measurement.edpaggregator.deploy.gcloud.eventgroups.EventGroupSyncFunction"
      extra_env_vars = join(",", compact([
        var.event_group_env_var,
        "CONFIG_BLOB_KEY=${local.event_group_sync_config.destination}",
        "EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name}",
        "SECURE_COMPUTATION_CONTROL_PLANE_TARGET=${var.secure_computation_public_api_target}",
        "SECURE_COMPUTATION_CERT_FILE=/secrets/cert-control-plane/data_watcher_tls.pem",
        "SECURE_COMPUTATION_PRIVATE_KEY_FILE=/secrets/key-control-plane/data_watcher_tls.key",
        "SECURE_COMPUTATION_CERT_COLLECTION_FILE=/secrets/secure-computation-ca/secure_computation_root.pem",
      ]))
      secret_mappings = join(",", compact([
        join(",", local.event_group_secret_mappings),
        "/secrets/secure-computation-ca/secure_computation_root.pem=${local.secure_computation_root_ca.secret_id}:latest",
      ]))
      uber_jar_path = var.event_group_uber_jar_path
    }
    data_availability_sync = {
      function_name = "data-availability-sync"
      entry_point   = "org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilitySyncFunction"
      extra_env_vars = join(",", compact([
        var.data_availability_env_var,
        "CONFIG_BLOB_KEY=${local.data_availability_sync_config.destination}",
        "EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name}",
        "SECURE_COMPUTATION_CONTROL_PLANE_TARGET=${var.secure_computation_public_api_target}",
      ]))
      secret_mappings = join(",", compact([
        join(",", local.data_availability_secret_mappings),
        "/secrets/secure-computation-ca/secure_computation_root.pem=${local.secure_computation_root_ca.secret_id}:latest",
      ]))
      uber_jar_path = var.data_availability_uber_jar_path
    }
    data_watcher_delete = {
      function_name   = "data-watcher-delete"
      entry_point     = "org.wfanet.measurement.securecomputation.deploy.gcloud.datawatcher.DataWatcherFunction"
      extra_env_vars  = "${var.data_watcher_delete_env_var},CONFIG_BLOB_KEY=${local.data_watcher_delete_config.destination},CONTROL_PLANE_THROTTLER_MILLIS=${var.data_watcher_delete_control_plane_throttler_millis}"
      secret_mappings = var.data_watcher_delete_secret_mapping
      uber_jar_path   = var.data_watcher_uber_jar_path # Uses same JAR as data_watcher
    }
    data_availability_cleanup = {
      function_name  = "data-availability-cleanup"
      entry_point    = "org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilityCleanupFunction"
      extra_env_vars = "${var.data_availability_cleanup_env_var},CONFIG_BLOB_KEY=${local.data_availability_sync_config.destination},EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name},SECURE_COMPUTATION_CONTROL_PLANE_TARGET=${var.secure_computation_public_api_target}"
      secret_mappings = join(",", distinct(compact(concat(
        split(",", var.data_availability_cleanup_secret_mapping),
        local.data_availability_secret_mappings,
        ["/secrets/secure-computation-ca/secure_computation_root.pem=${local.secure_computation_root_ca.secret_id}:latest"],
      ))))
      uber_jar_path = var.data_availability_cleanup_uber_jar_path
    }
    data_availability_monitor = {
      function_name   = "data-availability-monitor"
      entry_point     = "org.wfanet.measurement.edpaggregator.deploy.gcloud.dataavailability.DataAvailabilityMonitorFunction"
      extra_env_vars  = "${var.data_availability_monitor_env_var},CONFIG_BLOB_KEY=${local.data_availability_monitor_config.destination},EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name}"
      secret_mappings = ""
      uber_jar_path   = var.data_availability_monitor_uber_jar_path
    }
    vid_labeling_dispatcher = {
      function_name   = "vid-labeling-dispatcher"
      entry_point     = "org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling.VidLabelingDispatcherFunction"
      extra_env_vars  = "${var.vid_labeling_dispatcher_env_var},CONFIG_BLOB_KEY=${local.vid_labeling_dispatcher_config.destination},EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name}"
      secret_mappings = var.vid_labeling_dispatcher_secret_mapping
      uber_jar_path   = var.vid_labeling_dispatcher_uber_jar_path
    }
    vid_labeling_monitor = {
      function_name   = "vid-labeling-monitor"
      entry_point     = "org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling.VidLabelingMonitorFunction"
      extra_env_vars  = "${var.vid_labeling_monitor_env_var},CONFIG_BLOB_KEY=${local.vid_labeling_monitor_config.destination},EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name}"
      secret_mappings = var.vid_labeling_monitor_secret_mapping
      uber_jar_path   = var.vid_labeling_monitor_uber_jar_path
    }
    vid_labeling_healing_controller = {
      function_name = "vid-labeling-healing-controller"
      entry_point   = "org.wfanet.measurement.edpaggregator.deploy.gcloud.vidlabeling.VidLabelingHealingControllerFunction"
      extra_env_vars = join(",", compact([
        var.vid_labeling_healing_controller_env_var,
        "CONFIG_BLOB_KEY=${local.vid_labeling_dispatcher_config.destination}",
        "DATA_WATCHER_CONFIG_BLOB_KEY=${local.data_watcher_config.destination}",
        "EDPA_CONFIG_STORAGE_BUCKET=gs://${var.edpa_config_files_bucket_name}",
      ]))
      secret_mappings = var.vid_labeling_healing_controller_secret_mapping
      uber_jar_path   = var.vid_labeling_healing_controller_uber_jar_path
    }
  }

  # Pin each function revision to its own config so older instances can still
  # start during rollout and rollback.
  vid_labeling_dispatcher_config = {
    local_path  = var.vid_labeling_dispatcher_config_file_path
    destination = "vid-labeling-dispatcher-config-${filesha256(var.vid_labeling_dispatcher_config_file_path)}.textproto"
  }

  vid_labeling_monitor_config = {
    local_path  = var.vid_labeling_monitor_config_file_path
    destination = "vid-labeling-monitor-config-${filesha256(var.vid_labeling_monitor_config_file_path)}.textproto"
  }

  # Daily health checks select VidLabelingMonitor.runHealth with ?mode=health.
  # HTTP retries accommodate a busy monitor; stuck-phase recovery remains spaced
  # a day apart by the staleness threshold's 24h floor.
  vid_labeling_monitor_scheduler_config = {
    schedule                  = "30 6 * * *" # Daily at 06:30
    time_zone                 = "UTC"
    name                      = "vid-labeling-monitor-scheduler"
    function_url              = "https://${data.google_client_config.default.region}-${data.google_client_config.default.project}.cloudfunctions.net/vid-labeling-monitor?mode=health"
    scheduler_sa_display_name = "VID Labeling Monitor Health Scheduler"
    scheduler_sa_description  = "Service account for Cloud Scheduler to trigger VID labeling monitor health checks"
    scheduler_job_description = "Daily job running VID labeling staleness, stuck-phase recovery, and data-quality checks"
    scheduler_job_name        = "vid-labeling-monitor"
  }

  # Fallback dispatch recovers registered uploads after fast-path retries are exhausted.
  # ?mode=dispatch selects VidLabelingMonitor.runDispatch without health recovery.
  vid_labeling_dispatch_scheduler_config = {
    # Short fallback interval for development/cloud tests with bounded setup waits.
    # Long-lived deployments should run 1-4 times per day (every 6-24 hours);
    # newly registered uploads normally start through fast-path dispatch.
    schedule                  = "*/5 * * * *" # Every 5 minutes
    time_zone                 = "UTC"
    name                      = "vid-labeling-dispatch-sched"
    function_url              = "https://${data.google_client_config.default.region}-${data.google_client_config.default.project}.cloudfunctions.net/vid-labeling-monitor?mode=dispatch"
    scheduler_sa_display_name = "VID Labeling Dispatch Scheduler"
    scheduler_sa_description  = "Service account for Cloud Scheduler to trigger VID labeling dispatch"
    scheduler_job_description = "Five-minute job dispatching VID labeling WorkItems for newly-registered uploads"
    scheduler_job_name        = "vid-labeling-dispatcher"
  }

  vid_labeling_healing_controller_scheduler_config = {
    paused                    = !var.tee_consumers_enabled
    schedule                  = "*/5 * * * *"
    time_zone                 = "UTC"
    name                      = "vid-labeling-healing-sched"
    function_url              = "https://${data.google_client_config.default.region}-${data.google_client_config.default.project}.cloudfunctions.net/vid-labeling-healing-controller"
    scheduler_sa_display_name = "VID Labeling Healing Controller Scheduler"
    scheduler_sa_description  = "Triggers automatic VID-labeling healing progression"
    scheduler_job_description = "Runs the VID-labeling healing controller every five minutes"
    scheduler_job_name        = "vid-labeling-healing-controller"
    attempt_deadline          = "660s"
  }

  # Shared TEE-app flags (from BaseTeeAppRunner) reused by the three VID Labeling
  # workers. Per-app flags (subscription id, downstream queue) are appended in
  # vid_labeling_workers below.
  vid_labeling_common_app_flags = [
    "--edpa-tls-cert-secret-id", "edpa-tee-app-tls-pem",
    "--edpa-tls-cert-file-path", "/tmp/edpa_certs/edpa_tee_app_tls.pem",
    "--edpa-tls-key-secret-id", "edpa-tee-app-tls-key",
    "--edpa-tls-key-file-path", "/tmp/edpa_certs/edpa_tee_app_tls.key",
    "--secure-computation-cert-collection-secret-id", "securecomputation-root-ca",
    "--secure-computation-cert-collection-file-path", "/tmp/edpa_certs/secure_computation_root.pem",
    "--metadata-storage-cert-collection-secret-id", "edpaggregator-root-ca",
    "--metadata-storage-cert-collection-file-path", "/tmp/edpa_certs/edp_aggregator_root.pem",
    "--secure-computation-public-api-target", var.secure_computation_public_api_target,
    "--metadata-storage-public-api-target", var.metadata_storage_public_api_target,
    "--google-project-id", data.google_client_config.default.project,
  ]

  # Phase 0/1/2 TEE applications. Queue resource ids match queues_config.textproto
  # and each app's --*-queue / --subscription-id flags.
  vid_labeling_workers = {
    subpool_assigner = {
      queue = {
        topic_name            = "subpool-assigner-queue"
        subscription_name     = "subpool-assigner-subscription"
        ack_deadline_seconds  = 600
        max_delivery_attempts = 5
        minimum_backoff       = "10s"
        maximum_backoff       = "600s"
      }
      worker = {
        instance_template_name        = "subpool-assigner-template"
        base_instance_name            = "subpool-assigner"
        managed_instance_group_name   = "subpool-assigner-mig"
        mig_service_account_name      = "subpool-assigner-sa"
        single_instance_assignment    = 1
        min_replicas                  = 0
        max_replicas                  = 8
        machine_type                  = "n2d-highmem-16"
        java_tool_options             = "-Xmx96G -Djdk.util.jar.enableMultiRelease=false"
        docker_image                  = "ghcr.io/world-federation-of-advertisers/edp-aggregator/subpool_assigner:${var.image_tag}"
        tee_signed_image_repo         = "ghcr.io/world-federation-of-advertisers/edp-aggregator/subpool_assigner"
        mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
        app_flags = concat(local.vid_labeling_common_app_flags, [
          "--subscription-id", "subpool-assigner-subscription",
          "--vid-rank-builder-queue", "vid-rank-builder-queue",
          "--vid-labeler-queue", "vid-labeler-queue",
        ])
      }
    }
    vid_rank_builder = {
      queue = {
        topic_name            = "vid-rank-builder-queue"
        subscription_name     = "vid-rank-builder-subscription"
        ack_deadline_seconds  = 600
        max_delivery_attempts = 5
        minimum_backoff       = "10s"
        maximum_backoff       = "600s"
      }
      worker = {
        instance_template_name        = "vid-rank-builder-template"
        base_instance_name            = "vid-rank-builder"
        managed_instance_group_name   = "vid-rank-builder-mig"
        mig_service_account_name      = "vid-rank-builder-sa"
        single_instance_assignment    = 1
        min_replicas                  = 0
        max_replicas                  = 8
        machine_type                  = "n2d-highmem-16"
        java_tool_options             = "-Xmx96G -Djdk.util.jar.enableMultiRelease=false"
        docker_image                  = "ghcr.io/world-federation-of-advertisers/edp-aggregator/vid_rank_builder:${var.image_tag}"
        tee_signed_image_repo         = "ghcr.io/world-federation-of-advertisers/edp-aggregator/vid_rank_builder"
        mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
        app_flags = concat(local.vid_labeling_common_app_flags, [
          "--subscription-id", "vid-rank-builder-subscription",
          "--vid-labeler-queue", "vid-labeler-queue",
        ])
      }
    }
    vid_labeler = {
      queue = {
        topic_name            = "vid-labeler-queue"
        subscription_name     = "vid-labeler-subscription"
        ack_deadline_seconds  = 600
        max_delivery_attempts = 5
        minimum_backoff       = "10s"
        maximum_backoff       = "600s"
      }
      worker = {
        instance_template_name        = "vid-labeler-template"
        base_instance_name            = "vid-labeler"
        managed_instance_group_name   = "vid-labeler-mig"
        mig_service_account_name      = "vid-labeler-sa"
        single_instance_assignment    = 1
        min_replicas                  = 0
        max_replicas                  = 8
        machine_type                  = "n2d-highmem-16"
        java_tool_options             = "-Xmx96G -Djdk.util.jar.enableMultiRelease=false"
        docker_image                  = "ghcr.io/world-federation-of-advertisers/edp-aggregator/vid_labeler:${var.image_tag}"
        tee_signed_image_repo         = "ghcr.io/world-federation-of-advertisers/edp-aggregator/vid_labeler"
        mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
        app_flags = concat(local.vid_labeling_common_app_flags, [
          "--subscription-id", "vid-labeler-subscription",
        ])
      }
    }
    labeled_upload_validator = {
      queue = {
        topic_name            = "labeled-impression-validation-queue"
        subscription_name     = "labeled-impression-validation-subscription"
        ack_deadline_seconds  = 600
        max_delivery_attempts = 5
        minimum_backoff       = "10s"
        maximum_backoff       = "600s"
      }
      worker = {
        instance_template_name        = "labeled-upload-validator-template"
        base_instance_name            = "labeled-upload-validator"
        managed_instance_group_name   = "labeled-upload-validator-mig"
        mig_service_account_name      = "labeled-upload-validator-sa"
        single_instance_assignment    = 1
        min_replicas                  = 0
        max_replicas                  = var.labeled_upload_validator_max_replicas
        machine_type                  = "n2d-standard-4"
        java_tool_options             = "-Xmx8G -Djdk.util.jar.enableMultiRelease=false"
        max_attempt_runtime_seconds   = 3300
        docker_image                  = "ghcr.io/world-federation-of-advertisers/edp-aggregator/labeled_impression_validator:${var.image_tag}"
        tee_signed_image_repo         = "ghcr.io/world-federation-of-advertisers/edp-aggregator/labeled_impression_validator"
        mig_distribution_policy_zones = ["us-central1-a", "us-central1-b", "us-central1-c", "us-central1-f"]
        app_flags = concat(local.vid_labeling_common_app_flags, [
          "--subscription-id", "labeled-impression-validation-subscription",
          "--availability-config-key", local.data_availability_sync_config.destination,
          "--kingdom-public-api-target", var.kingdom_public_api_target,
          "--kingdom-cert-collection-secret-id", local.trusted_root_ca_collection.secret_id,
          ], var.labeled_upload_validator_quality_baseline_uri == "" ? [] : [
          "--quality-baseline-uri", var.labeled_upload_validator_quality_baseline_uri,
        ])
      }
    }
  }

  data_availability_sync_work_item_queue = {
    topic_name            = "data-availability-sync-queue"
    subscription_name     = "data-availability-sync-subscription"
    ack_deadline_seconds  = 600
    max_delivery_attempts = 100
    minimum_backoff       = "10s"
    maximum_backoff       = "600s"
  }

  data_availability_cleanup_work_item_queue = {
    topic_name            = "data-availability-cleanup-queue"
    subscription_name     = "data-availability-cleanup-subscription"
    ack_deadline_seconds  = 600
    max_delivery_attempts = 100
    minimum_backoff       = "10s"
    maximum_backoff       = "600s"
  }

  event_group_sync_work_item_queue = {
    topic_name            = "event-group-sync-queue"
    subscription_name     = "event-group-sync-subscription"
    ack_deadline_seconds  = 600
    max_delivery_attempts = 100
    minimum_backoff       = "10s"
    maximum_backoff       = "600s"
  }

  vid_labeling_dispatch_work_item_queue = {
    topic_name            = "vid-labeling-dispatch-queue"
    subscription_name     = "vid-labeling-dispatch-subscription"
    ack_deadline_seconds  = 600
    max_delivery_attempts = 100
    minimum_backoff       = "10s"
    maximum_backoff       = "600s"
  }

}

# Reuse the dashboard's role-admin bootstrap before creating the Logging role.
resource "time_sleep" "terraform_logging_role_admin_propagation" {
  depends_on      = [google_project_iam_member.terraform_role_admin]
  create_duration = "120s"
  triggers = {
    iam_binding = google_project_iam_member.terraform_role_admin.id
  }
}

resource "google_project_iam_custom_role" "terraform_logging_notification_rules" {
  depends_on  = [time_sleep.terraform_logging_role_admin_propagation]
  project     = data.google_client_config.default.project
  role_id     = "terraformLoggingNotificationRules"
  title       = "Terraform Logging Notification Rules"
  description = "Manage Logging notification rules required by log-based alerts."
  permissions = [
    "logging.notificationRules.create",
    "logging.notificationRules.delete",
    "logging.notificationRules.get",
    "logging.notificationRules.list",
    "logging.notificationRules.update",
  ]
}

module "edp_aggregator" {
  operator_alert_notification_channels  = var.edpa_operator_alert_route == null ? null : var.edpa_operator_alert_route.channels
  edpa_function_metric_policies_enabled = var.edpa_function_metric_policies_enabled
  edpa_worker_metric_policies_enabled   = var.edpa_worker_metric_policies_enabled

  operator_dashboard_project   = data.google_client_config.default.project
  operator_dashboard_templates = local.edpa_operator_dashboard_template_names

  vid_intermediate_cleanup              = var.vid_intermediate_cleanup
  vid_labeling_dispatch_work_item_queue = local.vid_labeling_dispatch_work_item_queue
  event_group_sync_memory               = var.event_group_sync_memory
  source                                = "../modules/edp-aggregator"

  edpa_impression_validation_metric_policies_enabled = var.edpa_impression_validation_metric_policies_enabled

  depends_on = [google_project_iam_member.terraform_metric_writer]

  impression_scrub_image_tag = var.image_tag
  impression_deletion_fixture = var.impression_deletion_fixture_enabled ? {
    metadata_target           = var.metadata_storage_public_api_target
    secure_computation_target = var.secure_computation_public_api_target
    scale_test                = var.impression_deletion_scale_test
  } : null

  tee_consumers_enabled                                 = var.tee_consumers_enabled
  requisition_fulfiller_config                          = local.requisition_fulfiller_config
  pubsub_iam_service_account_member                     = module.secure_computation.secure_computation_internal_iam_service_account_member
  edp_aggregator_bucket_name                            = var.secure_computation_storage_bucket_name
  config_files_bucket_name                              = var.edpa_config_files_bucket_name
  vid_models_bucket_name                                = var.vid_models_storage_bucket_name
  edp_aggregator_buckets_location                       = local.storage_bucket_location
  data_watcher_service_account_name                     = "edpa-data-watcher"
  data_watcher_trigger_service_account_name             = "edpa-data-watcher-trigger"
  data_watcher_delete_service_account_name              = "edpa-data-watcher-delete"
  data_watcher_delete_trigger_service_account_name      = "edpa-data-delete-trigger"
  terraform_service_account                             = var.terraform_service_account
  meta_impression_query_uber_jar_path                   = var.meta_impression_query_uber_jar_path
  meta_impression_query_data_provider_name              = try("dataProviders/${var.data_provider_resource_ids["meta"]}", null)
  meta_impression_query_edp_display_name                = "edpa_meta"
  meta_impression_query_ad_account_id_metadata_key      = var.meta_impression_query_ad_account_id_metadata_key
  kingdom_public_api_target                             = var.kingdom_public_api_target
  terraform_logging_notification_rules_role             = google_project_iam_custom_role.terraform_logging_notification_rules.id
  requisition_fetcher_service_account_name              = "edpa-requisition-fetcher"
  data_availability_sync_service_account_name           = "edpa-data-availability-sync"
  data_availability_cleanup_service_account_name        = "edpa-data-availability-cleanup"
  data_watcher_config                                   = local.data_watcher_config
  data_watcher_delete_config                            = local.data_watcher_delete_config
  requisition_fetcher_config                            = local.requisition_fetcher_config
  edps_config                                           = local.edps_config
  event_group_sync_config                               = local.event_group_sync_config
  event_group_sync_work_item_queue                      = local.event_group_sync_work_item_queue
  data_availability_sync_config                         = local.data_availability_sync_config
  model_bindings_json                                   = jsonencode({ modelBindings = local.model_bindings })
  results_fulfiller_event_descriptor                    = local.results_fulfiller_event_descriptor
  results_fulfiller_population_spec                     = local.results_fulfiller_population_spec
  vid_labeler_population_spec                           = local.vid_labeler_population_spec
  event_group_sync_additional_secret_ids                = ["event_group_scale-tls-key", "event_group_scale-tls-pem"]
  event_group_sync_service_account_name                 = "edpa-event-group-sync"
  event_group_sync_function_name                        = "event-group-sync"
  data_availability_sync_function_name                  = "data-availability-sync"
  data_availability_cleanup_function_name               = "data-availability-cleanup"
  edpa_tee_app_tls_key                                  = local.edpa_tee_app_tls_key
  edpa_tee_app_tls_pem                                  = local.edpa_tee_app_tls_pem
  data_watcher_tls_key                                  = local.data_watcher_tls_key
  data_watcher_tls_pem                                  = local.data_watcher_tls_pem
  data_availability_tls_key                             = local.data_availability_tls_key
  data_availability_tls_pem                             = local.data_availability_tls_pem
  requisition_fetcher_tls_key                           = local.requisition_fetcher_tls_key
  requisition_fetcher_tls_pem                           = local.requisition_fetcher_tls_pem
  secure_computation_root_ca                            = local.secure_computation_root_ca
  metadata_storage_root_ca                              = local.metadata_storage_root_ca
  trusted_root_ca_collection                            = local.trusted_root_ca_collection
  edps_certs                                            = local.edps_certs
  requisition_fetcher_scheduler_config                  = local.requisition_fetcher_scheduler_config
  cloud_function_configs                                = local.cloud_function_configs
  results_fulfiller_disk_image_family                   = "confidential-space"
  dns_managed_zone_name                                 = "googleapis-private"
  edp_aggregator_service_account_name                   = "edp-aggregator-internal"
  data_availability_monitor_service_account_name        = "edpa-data-avail-monitor"
  data_availability_monitor_config                      = local.data_availability_monitor_config
  edpa_scheduled_job_inventory                          = var.edpa_scheduled_job_inventory
  edpa_fetcher_data_providers                           = var.edpa_fetcher_data_providers
  edpa_fetcher_freshness_wait_minutes                   = var.edpa_fetcher_freshness_wait_minutes
  data_availability_monitor_scheduler_config            = local.data_availability_monitor_scheduler_config
  vid_labeling_workers                                  = local.vid_labeling_workers
  data_availability_sync_work_item_queue                = local.data_availability_sync_work_item_queue
  data_availability_cleanup_work_item_queue             = local.data_availability_cleanup_work_item_queue
  data_availability_cleanup_max_instances               = var.data_availability_cleanup_max_instances
  data_watcher_delete_max_instances                     = var.data_watcher_delete_max_instances
  data_availability_cleanup_alert_notification_channels = var.data_availability_cleanup_alert_notification_channels
  data_availability_cleanup_max_queue_age_seconds       = var.data_availability_cleanup_max_queue_age_seconds
  vid_labeling_dispatcher_service_account_name          = "edpa-vid-labeling-dispatcher"
  vid_labeling_monitor_service_account_name             = "edpa-vid-labeling-monitor"
  vid_labeling_dispatcher_config                        = local.vid_labeling_dispatcher_config
  vid_labeling_monitor_config                           = local.vid_labeling_monitor_config
  vid_labeling_monitor_scheduler_config                 = local.vid_labeling_monitor_scheduler_config
  vid_labeling_dispatch_scheduler_config                = local.vid_labeling_dispatch_scheduler_config
  spanner_instance                                      = google_spanner_instance.spanner_instance
  vid_labeling_trace_operator_member                    = "serviceAccount:${module.reporting_v2.vid_labeling_trace_operator_service_account_email}"

  vid_labeling_healing_controller_service_account_name = "edpa-vid-healing-controller"
  vid_labeling_healing_controller_scheduler_config     = local.vid_labeling_healing_controller_scheduler_config
  vid_labeling_healing_labeled_output_object_prefixes  = var.vid_labeling_healing_labeled_output_object_prefixes
  vid_labeling_healing_alert_notification_channels     = var.vid_labeling_healing_alert_notification_channels
  vid_labeling_availability_alert_thresholds           = var.vid_labeling_availability_alert_thresholds

  data_availability_publication_status_storage_roots = var.data_availability_publication_status_storage_roots
}
