spanner_processing_units                          = 1000
secure_computation_storage_bucket_name            = "secure-computation-storage-dev-bucket"
edpa_config_files_bucket_name                     = "edpa-configs-storage-dev-bucket"
data_watcher_config_file_path                     = "envs/dev/data-watcher-config.textproto"
data_watcher_delete_config_file_path              = "envs/dev/data-watcher-delete-config.textproto"
requisition_fetcher_config_file_path              = "envs/dev/requisition-fetcher-config.textproto"
event_data_provider_configs_file_path             = "envs/dev/event-data-provider-configs.textproto"
event_group_sync_config_file_path                 = "envs/dev/event-group-sync-config.textproto"
data_availability_sync_config_file_path           = "envs/dev/data-availability-sync-config.textproto"
data_availability_monitor_config_file_path        = "envs/dev/data-availability-monitor-config.textproto"
vid_labeling_dispatcher_config_file_path          = "envs/dev/vid-labeling-dispatcher-config.textproto"
vid_labeling_monitor_config_file_path             = "envs/dev/vid-labeling-monitor-config.textproto"
results_fulfiller_population_spec_file_path       = "envs/dev/results-fulfiller-population-spec.textproto"
reporting_operators                               = ["serviceAccount:cmms-operators@halo-cmm-dev.iam.gserviceaccount.com"]
report_trace_operators                            = ["serviceAccount:cmms-operators@halo-cmm-dev.iam.gserviceaccount.com"]
report_trace_observability_projects               = []
vid_labeling_trace_operators                      = ["serviceAccount:cmms-operators@halo-cmm-dev.iam.gserviceaccount.com"]
vid_labeling_trace_observability_projects         = []
event_group_scale_data_provider                   = "dataProviders/YeaFrRJNBFw"
vid_models_storage_bucket_name                    = "vid-models-storage-dev-bucket"
key_ring_name                                     = "test-key-ring"
results_fulfiller_event_proto_descriptor_blob_uri = "gs://edpa-configs-storage-dev-bucket/results_fulfiller_event_proto_descriptor.pb"
results_fulfiller_event_template_type_name        = "wfa.measurement.api.v2alpha.event_templates.testing.v1.TestEvent"
vid_labeler_population_spec_file_path             = "../../../proto/wfa/measurement/loadtest/dataprovider/hashonly_model_population_spec.textproto"
vid_labeler_population_spec_blob_uri              = "gs://edpa-configs-storage-dev-bucket/vid-labeler-population-spec.textproto"
edpa_model_line_population_spec_blob_uris = {
  "modelProviders/Wt5MH8egH4w/modelSuites/NrAN9F9SunM/modelLines/B16R2tctG4A" = "gs://edpa-configs-storage-dev-bucket/results-fulfiller-population-spec-small.textproto"
  "modelProviders/Wt5MH8egH4w/modelSuites/NrAN9F9SunM/modelLines/NY6atJUixwk" = "gs://edpa-configs-storage-dev-bucket/high-overlap-population-spec.textproto"
}

data_watcher_env_var                         = "CERT_FILE_PATH=/secrets/cert/data_watcher_tls.pem,PRIVATE_KEY_FILE_PATH=/secrets/key/data_watcher_tls.key,CERT_COLLECTION_FILE_PATH=/secrets/ca/secure_computation_root.pem,CONTROL_PLANE_TARGET=34.31.144.81:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.dev.halo-cmm.org,GOOGLE_PROJECT_ID=halo-cmm-dev,EDPA_CONFIG_STORAGE_BUCKET=gs://edpa-configs-storage-dev-bucket,OTEL_SERVICE_NAME=edpa.data_watcher,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_watcher_secret_mapping                  = "/secrets/key/data_watcher_tls.key=edpa-data-watcher-tls-key:latest,/secrets/cert/data_watcher_tls.pem=edpa-data-watcher-tls-pem:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest"
data_watcher_delete_env_var                  = "CERT_FILE_PATH=/secrets/cert/data_watcher_tls.pem,PRIVATE_KEY_FILE_PATH=/secrets/key/data_watcher_tls.key,CERT_COLLECTION_FILE_PATH=/secrets/ca/secure_computation_root.pem,CONTROL_PLANE_TARGET=v1alpha.secure-computation.dev.halo-cmm.org:8443,CONTROL_PLANE_CERT_HOST=data-watcher.secure-computation.dev.halo-cmm.org,GOOGLE_PROJECT_ID=halo-cmm-dev,EDPA_CONFIG_STORAGE_BUCKET=gs://edpa-configs-storage-dev-bucket,OTEL_SERVICE_NAME=edpa.data_watcher_delete,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_watcher_delete_secret_mapping           = "/secrets/key/data_watcher_tls.key=edpa-data-watcher-tls-key:latest,/secrets/cert/data_watcher_tls.pem=edpa-data-watcher-tls-pem:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest"
requisition_fetcher_env_var                  = "KINGDOM_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,EDPA_CONFIG_STORAGE_BUCKET=gs://edpa-configs-storage-dev-bucket,GOOGLE_PROJECT_ID=halo-cmm-dev,GRPC_REQUEST_INTERVAL=1s,METADATA_STORAGE_TARGET=136.113.166.193:8443,OTEL_SERVICE_NAME=edpa.requisition_fetcher,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000,METADATA_STORAGE_CERT_HOST=system.edp-aggregator.dev.halo-cmm.org,KINGDOM_EVENT_GROUP_REQUEST_INTERVAL=50ms,METADATA_REQUEST_INTERVAL=100ms,MAX_BUFFERED_REQUISITIONS_PER_REPORT=1000,FLUSH_INTERVAL=1m,PAGE_SIZE=200"
event_group_env_var                          = "KINGDOM_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,OTEL_SERVICE_NAME=edpa.event_group_sync,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000,THROTTLER_MILLIS=250"
data_availability_env_var                    = "KINGDOM_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,IMPRESSION_METADATA_TARGET=136.113.166.193:8443,IMPRESSION_METADATA_CERT_HOST=system.edp-aggregator.dev.halo-cmm.org,OTEL_SERVICE_NAME=edpa.data_availability,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_availability_cleanup_env_var            = "KINGDOM_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,IMPRESSION_METADATA_TARGET=system.edp-aggregator.dev.halo-cmm.org:8443,OTEL_SERVICE_NAME=edpa.data_availability_cleanup,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_availability_cleanup_secret_mapping     = "/secrets/key/edp7_tls.key=edp7-tls-key:latest,/secrets/cert/edp7_tls.pem=edp7-tls-pem:latest,/secrets/ca/kingdom_root.pem=trusted-root-ca:latest,/secrets/cert/data_availability/data_availability_tls.pem=edpa-data-availability-tls-pem:latest,/secrets/key/data_availability/data_availability_tls.key=edpa-data-availability-tls-key:latest,/secrets/ca/metadata_storage/edp_aggregator_root.pem=edpaggregator-root-ca:latest,/secrets/key_edpa_meta/edpa_meta_tls.key=edpa_meta-tls-key:latest,/secrets/cert_edpa_meta/edpa_meta_tls.pem=edpa_meta-tls-pem:latest,/secrets/key-video/edpa_video_pub_tls.key=edpa_video_pub-tls-key:latest,/secrets/cert-video/edpa_video_pub_tls.pem=edpa_video_pub-tls-pem:latest,/secrets/key-retail/edpa_retail_pub_tls.key=edpa_retail_pub-tls-key:latest,/secrets/cert-retail/edpa_retail_pub_tls.pem=edpa_retail_pub-tls-pem:latest"
data_availability_monitor_env_var            = "OTEL_SERVICE_NAME=edpa.data_availability_monitor,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_METRIC_EXPORT_INTERVAL=60000,IMPRESSION_METADATA_TARGET=system.edp-aggregator.dev.halo-cmm.org:8443,OTEL_LOGS_EXPORTER=logging"
vid_labeling_dispatcher_env_var              = "CONTROL_PLANE_TARGET=34.31.144.81:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.dev.halo-cmm.org,MODEL_LINES_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,MODEL_ROLLOUTS_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,MODEL_SHARDS_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,RAW_IMPRESSION_UPLOAD_TARGET=136.113.166.193:8443,RAW_IMPRESSION_UPLOAD_CERT_HOST=system.edp-aggregator.dev.halo-cmm.org,VID_LABELER_QUEUE_NAME=vid-labeler-queue,POOL_ASSIGNER_QUEUE_NAME=subpool-assigner-queue,GOOGLE_PROJECT_ID=halo-cmm-dev,OTEL_SERVICE_NAME=edpa.vid_labeling_dispatcher,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
vid_labeling_dispatcher_secret_mapping       = "/secrets/cert/edpa_tee_app_tls.pem=edpa-tee-app-tls-pem:latest,/secrets/key/edpa_tee_app_tls.key=edpa-tee-app-tls-key:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest,/secrets/ca/edpaggregator/edp_aggregator_root.pem=edpaggregator-root-ca:latest,/secrets/cert/edp7/edp7_tls.pem=edp7-tls-pem:latest,/secrets/key/edp7/edp7_tls.key=edp7-tls-key:latest,/secrets/cert/edpa_meta/edpa_meta_tls.pem=edpa_meta-tls-pem:latest,/secrets/key/edpa_meta/edpa_meta_tls.key=edpa_meta-tls-key:latest,/secrets/ca/kingdom/kingdom_root.pem=trusted-root-ca:latest"
vid_labeling_monitor_env_var                 = "CONTROL_PLANE_TARGET=34.31.144.81:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.dev.halo-cmm.org,MODEL_LINES_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,MODEL_ROLLOUTS_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,MODEL_SHARDS_TARGET=v2alpha.kingdom.dev.halo-cmm.org:8443,RAW_IMPRESSION_UPLOAD_TARGET=136.113.166.193:8443,RAW_IMPRESSION_UPLOAD_CERT_HOST=system.edp-aggregator.dev.halo-cmm.org,VID_LABELER_QUEUE_NAME=vid-labeler-queue,POOL_ASSIGNER_QUEUE_NAME=subpool-assigner-queue,OTEL_SERVICE_NAME=edpa.vid_labeling_monitor,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
vid_labeling_monitor_secret_mapping          = "/secrets/cert/edpa_tee_app_tls.pem=edpa-tee-app-tls-pem:latest,/secrets/key/edpa_tee_app_tls.key=edpa-tee-app-tls-key:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest,/secrets/ca/edpaggregator/edp_aggregator_root.pem=edpaggregator-root-ca:latest,/secrets/cert/edp7/edp7_tls.pem=edp7-tls-pem:latest,/secrets/key/edp7/edp7_tls.key=edp7-tls-key:latest,/secrets/cert/edpa_meta/edpa_meta_tls.pem=edpa_meta-tls-pem:latest,/secrets/key/edpa_meta/edpa_meta_tls.key=edpa_meta-tls-key:latest,/secrets/ca/kingdom/kingdom_root.pem=trusted-root-ca:latest"
duchy_worker1_id                             = "worker1"
duchy_worker2_id                             = "worker2"
duchy_aggregator_id                          = "aggregator"
duchy_aggregator_trustee_replicas            = 2
trustee_v2_mill_flags = [
  "--trus-tee-v2-enabled=true",
  "--trus-tee-v2-event-descriptor-set=/tmp/trustee_v2/event_descriptor_set.pb",
  "--trus-tee-v2-event-descriptor-set-blob-key=trustee-v2/event_descriptor_set.pb",
  "--trus-tee-v2-event-message-type=wfa.measurement.api.v2alpha.event_templates.testing.v1.TestEvent",
]
duchy_aggregator_computations_service_target = "10.128.0.6:8443"

# VID-labeling healing controller uses the same public API and TLS material as the dispatcher.
vid_labeling_healing_controller_env_var        = "RAW_IMPRESSION_UPLOAD_TARGET=136.113.166.193:8443,RAW_IMPRESSION_UPLOAD_CERT_HOST=system.edp-aggregator.dev.halo-cmm.org,CONTROL_PLANE_TARGET=34.31.144.81:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.dev.halo-cmm.org,GOOGLE_PROJECT_ID=halo-cmm-dev,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000,OTEL_SERVICE_NAME=edpa.vid_labeling_healing_controller"
vid_labeling_healing_controller_secret_mapping = "/secrets/cert/edpa_tee_app_tls.pem=edpa-tee-app-tls-pem:latest,/secrets/key/edpa_tee_app_tls.key=edpa-tee-app-tls-key:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest,/secrets/ca/edpaggregator/edp_aggregator_root.pem=edpaggregator-root-ca:latest"
vid_labeling_healing_labeled_output_object_prefixes = [
  "vid-labeled-impressions/edp/edp7/",
  "vid-labeled-impressions/edp/edpa_meta/",
]

data_watcher_delete_work_item_config_file_path = "envs/dev/data-watcher-delete-work-items-config.textproto"

meta_impression_query_ad_account_id_metadata_key = "ad_account_id"

# The shared GKE deployment runs this EDP7 sync daily at 06:00 UTC in preview.
edpa_fetcher_freshness_wait_minutes = 70

edpa_scheduled_job_inventory = {
  # Weekly at 06:00 UTC Sunday. Track both configured paths with one day of grace.
  recover-missing-impression-metadata-edp7-raw = {
    job = "recovery"
    labels = {
      container_name                                      = "recover-missing-impression-metadata-edp7-container"
      edpa_data_availability_recovery_edp_impression_path = "edp/edp7"
    }
    enabled_since_seconds = 1789389501
    max_age_seconds       = 691200
  }
  recover-missing-impression-metadata-edp7-vid-labeled = {
    job = "recovery"
    labels = {
      container_name                                      = "recover-missing-impression-metadata-edp7-container"
      edpa_data_availability_recovery_edp_impression_path = "vid-labeled-impressions/edp/edp7"
    }
    enabled_since_seconds = 1789389501
    max_age_seconds       = 691200
  }
  sync-event-group-activities-edp7-cronjob = {
    job = "event_group_activities"
    labels = {
      container_name     = "sync-event-group-activities-edp7-container"
      data_provider_name = "dataProviders/T5RryPMNong"
    }
    # Creation time of the enabled CronJob in the kingdom cluster.
    enabled_since_seconds = 1783555370
    max_age_seconds       = 90000
  }
}
