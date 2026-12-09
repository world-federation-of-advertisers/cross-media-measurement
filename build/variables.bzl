# Copyright 2020 The Measurement System Authors
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
Make variable strings used by build targets in project.
"""

MEASUREMENT_SYSTEM_REPO = "https://github.com/world-federation-of-advertisers/cross-media-measurement"

# Settings for the repositories where container images are stored.
IMAGE_REPOSITORY_SETTINGS = struct(
    # The container registry for targets which push or pull container images.
    #
    # For example, `gcr.io` for Google Cloud Container Registry or `docker.io`
    # for DockerHub.
    container_registry = "$(container_registry)",

    # Common prefix of container image repositories.
    repository_prefix = "$(image_repo_prefix)",

    # Common tag for container images.
    image_tag = "$(image_tag)",
)

# Settings for test Kubernetes deployments.
TEST_K8S_SETTINGS = struct(
    # Resource name of the aggregator Duchy's Certificate.
    aggregator_cert_name = "$(aggregator_cert_name)",
    # Resource name of the 1st worker Duchy's Certificate.
    worker1_cert_name = "$(worker1_cert_name)",
    # Resource name of the 2nd worker Duchy's Certificate.
    worker2_cert_name = "$(worker2_cert_name)",
    mc_name = "$(mc_name)",
    mc_api_key = "$(mc_api_key)",
    mc_cert_name = "$(mc_cert_name)",
    edp1_name = "$(edp1_name)",
    edp1_cert_name = "$(edp1_cert_name)",
    edp2_name = "$(edp2_name)",
    edp2_cert_name = "$(edp2_cert_name)",
    edp3_name = "$(edp3_name)",
    edp3_cert_name = "$(edp3_cert_name)",
    edp4_name = "$(edp4_name)",
    edp4_cert_name = "$(edp4_cert_name)",
    edp5_name = "$(edp5_name)",
    edp5_cert_name = "$(edp5_cert_name)",
    edp6_name = "$(edp6_name)",
    edp6_cert_name = "$(edp6_cert_name)",
    db_secret_name = "$(k8s_db_secret_name)",
    mc_config_secret_name = "$(k8s_mc_config_secret_name)",
    grafana_secret_name = "$(k8s_grafana_secret_name)",
    pdp_name = "$(pdp_name)",
    pdp_cert_name = "$(pdp_cert_name)",
    mp_name = "$(mp_name)",
)

GCLOUD_SETTINGS = struct(
    project = "$(google_cloud_project)",
    project_number = "$(google_cloud_project_number)",
    spanner_instance = "$(spanner_instance)",
    postgres_instance = "$(postgres_instance)",
    postgres_region = "$(postgres_region)",
    key_ring_location = "$(key_ring_location)",
)

AWS_SETTINGS = struct(
    postgres_host = "$(postgres_host)",
    postgres_port = "$(postgres_port)",
    postgres_credential_secret_name = "$(postgres_credential_secret_name)",
    postgres_region = "$(postgres_region)",
    s3_bucket = "$(s3_bucket)",
    s3_region = "$(s3_region)",
    amp_ingest_endpoint = "$(amp_ingest_endpoint)",
    amp_region = "$(amp_region)",
    kms_key_arn = "$(kms_key_arn)",
    private_ca_arn = "$(private_ca_arn)",
)

# Settings for Kingdom Kubernetes deployments.
KINGDOM_K8S_SETTINGS = struct(
    public_api_target = "$(kingdom_public_api_target)",
    system_api_target = "$(kingdom_system_api_target)",
    public_api_address_name = "$(kingdom_public_api_address_name)",
    system_api_address_name = "$(kingdom_system_api_address_name)",
)

# Settings for Duchy Kubernetes deployments.
DUCHY_K8S_SETTINGS = struct(
    certificate_id = "$(duchy_cert_id)",
    storage_bucket = "$(duchy_storage_bucket)",
    worker1_public_api_target = "$(worker1_public_api_target)",
    worker2_public_api_target = "$(worker2_public_api_target)",
    aggregator_public_api_target = "$(aggregator_public_api_target)",
    aggregator_system_api_target = "$(aggregator_system_api_target)",
    worker1_system_api_target = "$(worker1_system_api_target)",
    worker2_system_api_target = "$(worker2_system_api_target)",
    worker1_id = "$(worker1_id)",
    worker2_id = "$(worker2_id)",
    aggregator_id = "$(aggregator_id)",
    public_api_address_name = "$(duchy_public_api_address_name)",
    system_api_address_name = "$(duchy_system_api_address_name)",
    internal_api_address_name = "$(duchy_internal_api_address_name)",
    trustee_mill_subnetwork_cidr_range = "$(trustee_mill_subnetwork_cidr_range)",
    trustee_work_item_api_target = "$(trustee_work_item_api_target)",
    public_api_eip_allocs = "$(duchy_public_api_eip_allocs)",
    system_api_eip_allocs = "$(duchy_system_api_eip_allocs)",
)

# Settings for Reporting Kubernetes deployments.
REPORTING_K8S_SETTINGS = struct(
    public_api_address_name = "$(reporting_public_api_address_name)",
    basic_reports_enabled = "$(basic_reports_enabled)",
    reporting_set_reporting_unit_components_enabled = "$(reporting_set_reporting_unit_components_enabled)",
    event_message_type_url = "$(event_message_type_url)",
    mcp_host = "$(mcp_host)",
    oauth_issuer = "$(oauth_issuer)",
    oauth_protected_resource = "$(oauth_protected_resource)",
)

# Settings for Population DataProvider Kubernetes objects.
PDP_K8S_SETTINGS = struct(
    pdp_name = "$(pdp_name)",
    pdp_cert_name = "$(pdp_cert_name)",
    event_message_type_url = REPORTING_K8S_SETTINGS.event_message_type_url,
)

# Settings for simulator Kubernetes deployments.
SIMULATOR_K8S_SETTINGS = struct(
    mc_name = "$(mc_name)",
    mc_api_key = "$(mc_api_key)",
    edp1_name = "$(edp1_name)",
    edp1_cert_name = "$(edp1_cert_name)",
    edp2_name = "$(edp2_name)",
    edp2_cert_name = "$(edp2_cert_name)",
    edp3_name = "$(edp3_name)",
    edp3_cert_name = "$(edp3_cert_name)",
    edp4_name = "$(edp4_name)",
    edp4_cert_name = "$(edp4_cert_name)",
    edp5_name = "$(edp5_name)",
    edp5_cert_name = "$(edp5_cert_name)",
    edp6_name = "$(edp6_name)",
    edp6_cert_name = "$(edp6_cert_name)",
)

PANEL_EXCHANGE_SETTINGS = struct(
    party_type = "$(party_type)",
    party_id = "$(party_id)",
    recurring_exchange_ids = "$(recurring_exchange_ids)",
    cluster_service_account_name = "$(cluster_service_account_name)",
    private_storage_bucket = "$(private_storage_bucket)",
    dataflow_region = "$(dataflow_region)",
    dataflow_temp_storage_bucket = "$(dataflow_temp_storage_bucket)",
    kms_region = "$(kms_region)",
    kms_key_ring = "$(kms_key_ring)",
    kms_key = "$(kms_key)",
    private_ca_region = "$(private_ca_region)",
    private_ca_name = "$(private_ca_name)",
    private_ca_pool_id = "$(private_ca_pool_id)",
    cert_common_name = "$(cert_common_name)",
    cert_organization = "$(cert_organization)",
    cert_dns_name = "$(cert_dns_name)",
)

# Config for Panel Exchange Client Example Daemon.
EXAMPLE_PANEL_EXCHANGE_CLIENT_DAEMON_CONFIG = struct(
    edp_name = "$(edp_name)",
    mp_name = "$(mp_name)",
)

# Config for Kingdom-less Panel Exchange Client Example Daemon.
EXAMPLE_KINGDOMLESS_PANEL_EXCHANGE_CLIENT_DAEMON_CONFIG = struct(
    edp_id = "$(edp_id)",
    mp_id = "$(mp_id)",
    recurring_exchange_ids = "$(recurring_exchange_ids)",
)

# Settings for deploying tests to Google Cloud.
PANEL_EXCHANGE_CLIENT_TEST_GOOGLE_CLOUD_SETTINGS = struct(
    secret_name = "$(k8s_secret_name)",
    cloud_storage_project = "$(cloud_storage_project)",
    cloud_storage_bucket = "$(cloud_storage_bucket)",
)

TEST_EDPA_SETTINGS = struct(
    public_api_target = "$(edpa_public_api_target)",
    requisition_fetcher_endpoint = "$(requisition_fetcher_endpoint)",
    storage_bucket = "$(storage_bucket)",
    model_line = "$(model_line)",
)

TRUSTEE_WORK_ITEM_QUEUE_PROVISIONED = "trustee_work_item_queue_provisioned"

def secure_computation_cue_tags(secret_name):
    """Returns selected CUE tags for Secure Computation, including the default polling-only deployment."""
    tags = {
        "container_registry": IMAGE_REPOSITORY_SETTINGS.container_registry,
        "google_cloud_project": GCLOUD_SETTINGS.project,
        "image_repo_prefix": IMAGE_REPOSITORY_SETTINGS.repository_prefix,
        "image_tag": IMAGE_REPOSITORY_SETTINGS.image_tag,
        "secret_name": secret_name,
        "spanner_instance": GCLOUD_SETTINGS.spanner_instance,
    }
    configs = {}
    for provisioned in [False, True]:
        for dead_letter_disabled in [False, True]:
            for publication_disabled in [False, True]:
                defines = {}
                if provisioned:
                    defines[TRUSTEE_WORK_ITEM_QUEUE_PROVISIONED] = "true"
                if dead_letter_disabled:
                    defines["dead_letter_processing_enabled"] = "false"
                if publication_disabled:
                    defines["work_item_publication_enabled"] = "false"
                config_tags = dict(tags, **{
                    TRUSTEE_WORK_ITEM_QUEUE_PROVISIONED: "true" if provisioned else "false",
                    "dead_letter_processing_enabled": "false" if dead_letter_disabled else "true",
                    "work_item_publication_enabled": "false" if publication_disabled else "true",
                })
                if defines:
                    config = "secure_computation_" + "_".join(defines.keys())
                    native.config_setting(name = config, define_values = defines)
                    configs[":" + config] = config_tags
                else:
                    configs["//conditions:default"] = config_tags
    return select(configs)

TRUSTEE_WORK_ITEM_INVOCATION_ENABLED = "trustee_work_item_invocation_enabled"
