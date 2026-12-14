spanner_processing_units                          = 1000
secure_computation_storage_bucket_name            = "secure-computation-storage-head-bucket"
edpa_config_files_bucket_name                     = "edpa-configs-storage-head-bucket"
data_watcher_config_file_path                     = "envs/head/data-watcher-config.textproto"
data_watcher_delete_config_file_path              = "envs/head/data-watcher-delete-config.textproto"
requisition_fetcher_config_file_path              = "envs/head/requisition-fetcher-config.textproto"
event_data_provider_configs_file_path             = "envs/head/event-data-provider-configs.textproto"
event_group_sync_config_file_path                 = "envs/head/event-group-sync-config.textproto"
data_availability_sync_config_file_path           = "envs/head/data-availability-sync-config.textproto"
data_availability_monitor_config_file_path        = "envs/head/data-availability-monitor-config.textproto"
vid_labeling_dispatcher_config_file_path          = "envs/head/vid-labeling-dispatcher-config.textproto"
vid_labeling_monitor_config_file_path             = "envs/head/vid-labeling-monitor-config.textproto"
results_fulfiller_population_spec_file_path       = "envs/head/results-fulfiller-population-spec.textproto"
reporting_operators                               = []
report_trace_operators                            = []
report_trace_observability_projects               = []
vid_labeling_trace_operators                      = []
vid_labeling_trace_observability_projects         = []
event_group_scale_data_provider                   = "dataProviders/eO3DIA2ihRw"
vid_models_storage_bucket_name                    = "vid-models-storage-head-bucket"
key_ring_name                                     = "halo"
results_fulfiller_event_proto_descriptor_blob_uri = "gs://edpa-configs-storage-head-bucket/results_fulfiller_event_proto_descriptor.pb"
results_fulfiller_event_template_type_name        = "wfa.measurement.api.v2alpha.event_templates.testing.v1.TestEvent"
edpa_model_line_population_spec_blob_uris = {
  "modelProviders/PYauXl6kcsA/modelSuites/IvSb6madWtE/modelLines/DOfmLYTmbbY" = "gs://edpa-configs-storage-head-bucket/results-fulfiller-population-spec.textproto"
  "modelProviders/PYauXl6kcsA/modelSuites/IvSb6madWtE/modelLines/Ijl7HSq9VAc" = "gs://edpa-configs-storage-head-bucket/high-overlap-population-spec.textproto"
}
vid_labeler_population_spec_file_path = "../../../proto/wfa/measurement/loadtest/dataprovider/hashonly_model_population_spec.textproto"
vid_labeler_population_spec_blob_uri  = "gs://edpa-configs-storage-head-bucket/vid-labeler-population-spec.textproto"

data_watcher_env_var                         = "CERT_FILE_PATH=/secrets/cert/data_watcher_tls.pem,PRIVATE_KEY_FILE_PATH=/secrets/key/data_watcher_tls.key,CERT_COLLECTION_FILE_PATH=/secrets/ca/secure_computation_root.pem,CONTROL_PLANE_TARGET=v1alpha.secure-computation.head.halo-cmm.org:8443,CONTROL_PLANE_CERT_HOST=data-watcher.secure-computation.head.halo-cmm.org,EDPA_CONFIG_STORAGE_BUCKET=gs://edpa-configs-storage-head-bucket,GOOGLE_PROJECT_ID=halo-cmm-head,OTEL_SERVICE_NAME=edpa.data_watcher,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_watcher_secret_mapping                  = "/secrets/key/data_watcher_tls.key=edpa-data-watcher-tls-key:latest,/secrets/cert/data_watcher_tls.pem=edpa-data-watcher-tls-pem:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest"
data_watcher_delete_env_var                  = "CERT_FILE_PATH=/secrets/cert/data_watcher_tls.pem,PRIVATE_KEY_FILE_PATH=/secrets/key/data_watcher_tls.key,CERT_COLLECTION_FILE_PATH=/secrets/ca/secure_computation_root.pem,CONTROL_PLANE_TARGET=v1alpha.secure-computation.head.halo-cmm.org:8443,CONTROL_PLANE_CERT_HOST=data-watcher.secure-computation.head.halo-cmm.org,GOOGLE_PROJECT_ID=halo-cmm-head,EDPA_CONFIG_STORAGE_BUCKET=gs://edpa-configs-storage-head-bucket,OTEL_SERVICE_NAME=edpa.data_watcher_delete,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_watcher_delete_secret_mapping           = "/secrets/key/data_watcher_tls.key=edpa-data-watcher-tls-key:latest,/secrets/cert/data_watcher_tls.pem=edpa-data-watcher-tls-pem:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest"
requisition_fetcher_env_var                  = "KINGDOM_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,EDPA_CONFIG_STORAGE_BUCKET=gs://edpa-configs-storage-head-bucket,GOOGLE_PROJECT_ID=halo-cmm-head,GRPC_REQUEST_INTERVAL=1s,METADATA_STORAGE_TARGET=system.edp-aggregator.head.halo-cmm.org:8443,OTEL_SERVICE_NAME=edpa.requisition_fetcher,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000,KINGDOM_EVENT_GROUP_REQUEST_INTERVAL=50ms,PAGE_SIZE=200"
event_group_env_var                          = "KINGDOM_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,OTEL_SERVICE_NAME=edpa.event_group_sync,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_availability_env_var                    = "KINGDOM_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,IMPRESSION_METADATA_TARGET=system.edp-aggregator.head.halo-cmm.org:8443,OTEL_SERVICE_NAME=edpa.data_availability,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_availability_cleanup_env_var            = "KINGDOM_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,IMPRESSION_METADATA_TARGET=system.edp-aggregator.head.halo-cmm.org:8443,OTEL_SERVICE_NAME=edpa.data_availability_cleanup,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
data_availability_cleanup_secret_mapping     = "/secrets/key/edp7_tls.key=edp7-tls-key:latest,/secrets/cert/edp7_tls.pem=edp7-tls-pem:latest,/secrets/ca/kingdom_root.pem=trusted-root-ca:latest,/secrets/cert/data_availability/data_availability_tls.pem=edpa-data-availability-tls-pem:latest,/secrets/key/data_availability/data_availability_tls.key=edpa-data-availability-tls-key:latest,/secrets/ca/metadata_storage/edp_aggregator_root.pem=edpaggregator-root-ca:latest,/secrets/key_edpa_meta/edpa_meta_tls.key=edpa_meta-tls-key:latest,/secrets/cert_edpa_meta/edpa_meta_tls.pem=edpa_meta-tls-pem:latest,/secrets/key-video/edpa_video_pub_tls.key=edpa_video_pub-tls-key:latest,/secrets/cert-video/edpa_video_pub_tls.pem=edpa_video_pub-tls-pem:latest,/secrets/key-retail/edpa_retail_pub_tls.key=edpa_retail_pub-tls-key:latest,/secrets/cert-retail/edpa_retail_pub_tls.pem=edpa_retail_pub-tls-pem:latest"
data_availability_monitor_env_var            = "OTEL_SERVICE_NAME=edpa.data_availability_monitor,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_METRIC_EXPORT_INTERVAL=60000,IMPRESSION_METADATA_TARGET=system.edp-aggregator.head.halo-cmm.org:8443,OTEL_LOGS_EXPORTER=logging"
vid_labeling_dispatcher_env_var              = "CONTROL_PLANE_TARGET=34.9.8.148:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.head.halo-cmm.org,MODEL_LINES_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,MODEL_ROLLOUTS_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,MODEL_SHARDS_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,RAW_IMPRESSION_UPLOAD_TARGET=35.226.29.141:8443,RAW_IMPRESSION_UPLOAD_CERT_HOST=system.edp-aggregator.head.halo-cmm.org,VID_LABELER_QUEUE_NAME=vid-labeler-queue,POOL_ASSIGNER_QUEUE_NAME=subpool-assigner-queue,GOOGLE_PROJECT_ID=halo-cmm-head,OTEL_SERVICE_NAME=edpa.vid_labeling_dispatcher,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
vid_labeling_dispatcher_secret_mapping       = "/secrets/cert/edpa_tee_app_tls.pem=edpa-tee-app-tls-pem:latest,/secrets/key/edpa_tee_app_tls.key=edpa-tee-app-tls-key:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest,/secrets/ca/edpaggregator/edp_aggregator_root.pem=edpaggregator-root-ca:latest,/secrets/cert/edp7/edp7_tls.pem=edp7-tls-pem:latest,/secrets/key/edp7/edp7_tls.key=edp7-tls-key:latest,/secrets/cert/edpa_meta/edpa_meta_tls.pem=edpa_meta-tls-pem:latest,/secrets/key/edpa_meta/edpa_meta_tls.key=edpa_meta-tls-key:latest,/secrets/ca/kingdom/kingdom_root.pem=trusted-root-ca:latest"
vid_labeling_monitor_env_var                 = "CONTROL_PLANE_TARGET=34.9.8.148:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.head.halo-cmm.org,MODEL_LINES_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,MODEL_ROLLOUTS_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,MODEL_SHARDS_TARGET=v2alpha.kingdom.head.halo-cmm.org:8443,RAW_IMPRESSION_UPLOAD_TARGET=35.226.29.141:8443,RAW_IMPRESSION_UPLOAD_CERT_HOST=system.edp-aggregator.head.halo-cmm.org,VID_LABELER_QUEUE_NAME=vid-labeler-queue,POOL_ASSIGNER_QUEUE_NAME=subpool-assigner-queue,OTEL_SERVICE_NAME=edpa.vid_labeling_monitor,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000"
vid_labeling_monitor_secret_mapping          = "/secrets/cert/edpa_tee_app_tls.pem=edpa-tee-app-tls-pem:latest,/secrets/key/edpa_tee_app_tls.key=edpa-tee-app-tls-key:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest,/secrets/ca/edpaggregator/edp_aggregator_root.pem=edpaggregator-root-ca:latest,/secrets/cert/edp7/edp7_tls.pem=edp7-tls-pem:latest,/secrets/key/edp7/edp7_tls.key=edp7-tls-key:latest,/secrets/cert/edpa_meta/edpa_meta_tls.pem=edpa_meta-tls-pem:latest,/secrets/key/edpa_meta/edpa_meta_tls.key=edpa_meta-tls-key:latest,/secrets/ca/kingdom/kingdom_root.pem=trusted-root-ca:latest"
duchy_worker1_id                             = "worker1"
duchy_worker2_id                             = "worker2"
duchy_aggregator_id                          = "aggregator"
duchy_aggregator_computations_service_target = "10.128.0.50:8443"

# VID-labeling healing controller uses the same public API and TLS material as the dispatcher.
vid_labeling_healing_controller_env_var        = "RAW_IMPRESSION_UPLOAD_TARGET=35.226.29.141:8443,RAW_IMPRESSION_UPLOAD_CERT_HOST=system.edp-aggregator.head.halo-cmm.org,CONTROL_PLANE_TARGET=34.9.8.148:8443,CONTROL_PLANE_CERT_HOST=v1alpha.secure-computation.head.halo-cmm.org,GOOGLE_PROJECT_ID=halo-cmm-head,OTEL_METRICS_EXPORTER=google_cloud_monitoring,OTEL_TRACES_EXPORTER=google_cloud_trace,OTEL_LOGS_EXPORTER=logging,OTEL_METRIC_EXPORT_INTERVAL=60000,OTEL_SERVICE_NAME=edpa.vid_labeling_healing_controller"
vid_labeling_healing_controller_secret_mapping = "/secrets/cert/edpa_tee_app_tls.pem=edpa-tee-app-tls-pem:latest,/secrets/key/edpa_tee_app_tls.key=edpa-tee-app-tls-key:latest,/secrets/ca/secure_computation_root.pem=securecomputation-root-ca:latest,/secrets/ca/edpaggregator/edp_aggregator_root.pem=edpaggregator-root-ca:latest"
vid_labeling_healing_labeled_output_object_prefixes = [
  "vid-labeled-impressions/edp/edp7/",
  "vid-labeled-impressions/edp/edpa_meta/",
]

data_watcher_delete_work_item_config_file_path = "envs/head/data-watcher-delete-work-items-config.textproto"

meta_impression_query_ad_account_id_metadata_key = "ad_account_id"

# The shared GKE deployment runs this EDP7 sync daily at 06:00 UTC in preview.
edpa_scheduled_job_inventory = {
  # Requisition Fetcher providers configured in requisition-fetcher-config.textproto.
  # These providers were enabled before the inventory was added; use the config revision as the lower bound.
  requisition-fetcher-Z1YwJJmvvN8 = {
    job                   = "fetcher_provider"
    labels                = { edpa_data_provider_name = "dataProviders/Z1YwJJmvvN8" }
    enabled_since_seconds = 1794347748
    max_age_seconds       = 1200
  }
  requisition-fetcher-YpCPT-x89j4 = {
    job                   = "fetcher_provider"
    labels                = { edpa_data_provider_name = "dataProviders/YpCPT-x89j4" }
    enabled_since_seconds = 1794347748
    max_age_seconds       = 1200
  }
  requisition-fetcher-DikW9D-jyWk = {
    job                   = "fetcher_provider"
    labels                = { edpa_data_provider_name = "dataProviders/DikW9D-jyWk" }
    enabled_since_seconds = 1794347748
    max_age_seconds       = 1200
  }
  requisition-fetcher-TiyslcBcEfA = {
    job                   = "fetcher_provider"
    labels                = { edpa_data_provider_name = "dataProviders/TiyslcBcEfA" }
    enabled_since_seconds = 1794347748
    max_age_seconds       = 1200
  }
  sync-event-group-activities-edp7-cronjob = {
    job = "event_group_activities"
    labels = {
      container_name     = "sync-event-group-activities-edp7-container"
      data_provider_name = "dataProviders/Z1YwJJmvvN8"
    }
    # Creation time of the enabled CronJob in the kingdom cluster.
    enabled_since_seconds = 1783462751
    max_age_seconds       = 90000
  }
}
