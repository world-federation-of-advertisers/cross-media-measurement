# Halo Reporting V2 Server Deployment on GKE

## Background

The configuration for the [`dev` environment](../../src/main/k8s/dev) can be
used as the basis for deploying CMMS components using Google Kubernetes Engine
(GKE) on another Google Cloud project.

Many operations can be done either via the gcloud CLI or the Google Cloud web
console. This guide picks whichever is most convenient for that operation. Feel
free to use whichever you prefer.

### What are we creating/deploying?

-   1 Cloud SQL managed PostgreSQL database
-   2 Cloud Spanner databases
    -   `access`
    -   `reporting`
-   1 GKE cluster
    -   3 Kubernetes secret
        -   `certs-and-configs`
        -   `signing`
        -   `mc-config`
    -   1 Kubernetes configmap
        -   `config-files`
    -   5 Kubernetes services
        -   `postgres-internal-reporting-server` (Cluster IP)
        -   `reporting-v2alpha-public-api-server` (External load balancer)
        -   `reporting-grpc-gateway` (External load balancer)
        -   `access-internal-api-server` (Cluster IP)
        -   `access-public-api-server` (External load balancer)
    -   5 Kubernetes deployments
        -   `postgres-internal-reporting-server-deployment`
        -   `reporting-v2alpha-public-api-server-deployment`
        -   `reporting-grpc-gateway`
        -   `access-internal-api-server`
        -   `access-public-api-server`
    -   2 Kubernetes cron job
        -   `report-scheduling`
        -   `report-result-post-processor`
    -   8 Kubernetes network policies
        -   `postgres-internal-reporting-server-network-policy`
        -   `reporting-v2alpha-public-api-server-network-policy`
        -   `reporting-grpc-gateway-network-policy`
        -   `report-scheduling-network-policy`
        -   `report-result-post-processor`
        -   `access-internal-api-server-network-policy`
        -   `access-public-api-server-network-policy`
        -   `default-deny-ingress-and-egress`

## Before you start

See [Machine Setup](machine-setup.md).

## Provision Google Cloud Project infrastructure

This can be done using Terraform. See [the guide](terraform.md) to use the
example configuration for Reporting.

Include system workloads and rolling-update surge pods when sizing the node pool.
A replacement pod must fit while its predecessor remains available. The
Halo-managed Reporting pool permits an additional autoscaled node for rollouts.

Applying the Terraform configuration will create a new cluster. You can use the
`gcloud` CLI to obtain credentials so that you can access the cluster via
`kubectl`. For example:

```shell
gcloud container clusters get-credentials reporting
```

Applying the Terraform configuration will also create external IP resources and
output the resource names. These will be needed in later steps.

## Add metrics to the cluster (optional)

See [Metrics Deployment](metrics-deployment.md).

## Build and push the container images (not recommended)

If you aren't using pre-built release images, you can build the images yourself
from source and push them to a container registry. Specify the registry and the
repository prefix as appropriate. For example, if pushing to GitHub Packages
container registry (ghcr.io) for org `my-gh-org` with image tag `build-0001`,
you would run

```shell
bazel run -c opt //src/main/docker:push_all_reporting_gke_images \
  --define container_registry=ghcr.io \
  --define image_repo_prefix=my-gh-org --define image_tag=build-0001
```

Tip: If you're using [Hybrid Development](../building.md#hybrid-development) for
containerized builds, replace `bazel build` with `tools/bazel-container build`
and `bazel run` with `tools/bazel-container-run`.

## Generate the K8s Kustomization

Populating a cluster is generally done by applying a K8s Kustomization. You can
use the `dev` configuration as a base to get started. The Kustomization is
generated using Bazel rules from files written in [CUE](https://cuelang.org/).

To generate the `dev` Kustomization, run the following (substituting your own
values, including the image tag for the desired
[release](https://github.com/world-federation-of-advertisers/cross-media-measurement/releases)):

```shell
bazel build //src/main/k8s/dev:reporting_v2.tar \
  --define container_registry=ghcr.io \
  --define image_repo_prefix=world-federation-of-advertisers \
  --define image_tag=0.5.28 \
  --define reporting_public_api_address_name=reporting-v2alpha \
  --define google_cloud_project=halo-cmm-dev \
  --define postgres_instance=dev-postgres \
  --define postgres_region=us-central1 \
  --define kingdom_public_api_target=v2alpha.kingdom.dev.halo-cmm.org:8443 \
  --define 'event_message_type_url=type.googleapis.com/halo_cmm.origin.uk.eventtemplate.v1.EventMessage' \
  --define basic_reports_enabled=true \
  --define reporting_set_reporting_unit_components_enabled=false \
  --define spanner_instance=instance \
  --define pdp_name=dataProviders/KnvDaDC7QKA \
  --define mcp_host= \
  --define oauth_issuer= \
  --define oauth_protected_resource=
```

Note: The value of the `spanner_instance` variable is only used when
`basic_reports_enabled` is `true`. When `basic_reports` is `false`, you can use
a dummy value for `spanner_instance`.

Note: `reporting_set_reporting_unit_components_enabled` gates whether `BasicReport`
`ReportingUnit`s may reference `ReportingSet`s (with a server-synthesized
`campaign_group`) rather than only `DataProvider`s. Set it to `false`; it should
remain `false` until the feature is fully released.

Extract the generated archive to some directory.

### Configure report validation and correction

The `report-result-post-processor` supports `--enable-validation` and
`--enable-correction`, both defaulting to `true`. In the Reporting CUE
configuration, set `_reportResultValidationEnabled` and
`_reportResultCorrectionEnabled` respectively before generating the Kustomization.

Validation runs report quality checks and, when correction is enabled,
large-correction checks. Disabling validation skips these checks; correction
still enforces the solver's mathematical constraints and requires a solution.
With validation enabled and correction disabled, the original results are
checked. Quality issues are logged without changing measurements or failing
the BasicReport.

Report assembly and processed-result writeback run in every mode. Disabling
correction skips the solver and consistency adjustments, preserving the original
reach, impression, and frequency values while calculating derived metrics.
Set both options to `false` for assembly only. The job still requires valid
input structure and a positive population.

Per-report lifecycle logs include `xmm.noise_correction.validation_enabled` and
`xmm.noise_correction.correction_enabled` to identify the selected flags.

### Configure noise-correction diagnostic logging

The reusable Reporting configuration defaults
`_logNoiseCorrectionValues` to `false`. The `dev` GKE configuration used above
sets it to `true`, which passes `--log-noise-correction-values=true` to the
`report-result-post-processor`.

When enabled, application logs may include report-result values after noise but
before correction, corrected values, solver residuals, numerical constraint
mismatches, and bounded exception tracebacks. It does not add logging of raw
pre-noise inputs. Enable it only where log access and retention policies permit
these values.

When adapting the `dev` configuration for a deployment that should not emit
these diagnostics, remove its `_logNoiseCorrectionValues: true` assignment or
set it to `false` in the deployment-specific copy of
[`reporting_v2_gke.cue`](../../src/main/k8s/dev/reporting_v2_gke.cue) before
generating the Kustomization. The base default remains `false` in
[`reporting_v2.cue`](../../src/main/k8s/reporting_v2.cue).

You can customize this generated object configuration with your own settings
such as the number of replicas per deployment, the memory and CPU requirements
of each container, and the JVM options of each container.

For the internal reporting server container specifically, we recommend a JVM
max heap size of at least 512M within a container memory limit of at least
1Gi, and a CPU request of at least 500m with no CPU limit (allow the
container to burst using spare node capacity rather than capping it). Load
testing with report-creation requests producing hundreds of metrics found
that the previous smaller defaults (a 64M heap inherited from this
environment's default, a 384Mi memory limit, and a 100m CPU request with
no explicit heap override) caused both OOMKilled crashes and CPU-throttling-driven
latency of several seconds per request. These recommended values are
a starting point based on that testing, not a guarantee for every workload;
size your own node pools with enough spare CPU capacity to support bursting
above the request under load.

The reporting-v2alpha-public-api-server container, which builds every Metric
in a report in memory before dispatching it, needs similar headroom: we
recommend a JVM max heap size of at least 384M within a container memory
limit of at least 768Mi, and a CPU request of at least 500m with no CPU
limit. The same load testing found the smaller defaults for this container
(a 64M heap, 320Mi memory, and a 25m CPU request) left a multi-second
CPU-and-GC-bound stall in report-creation requests that raising these
values measurably shrank.

### Tune large-report creation and polling

The Reporting public API, ReportScheduling, and BasicReportsReports accept
these flags. The table shows the values supplied by the shared
[Reporting configuration](../../src/main/k8s/reporting_v2.cue); deployment-specific
overrides can differ.

| Flag | Shared deployment value | Purpose |
| --- | --- | --- |
| `--reporting-metric-batch-size` | `8` | Maximum Metrics in a Reporting create/get batch, from 1 to 1,000. |
| `--kingdom-measurement-create-batch-size` | `2` | Maximum Measurements in a Kingdom create batch, from 1 to 50. |
| `--kingdom-measurement-get-batch-size` | `50` | Maximum Measurements in a Kingdom get batch, from 1 to 50. |
| `--kingdom-measurement-batch-concurrency` | `32` | Maximum concurrent Kingdom batch calls within a create/sync operation. |

Report creation remains synchronous. Smaller metric batches bound the work
inside each RPC; concurrent Kingdom calls reduce the number of sequential
creation rounds. Increasing concurrency also increases server load and the
memory held by decoded get responses. Simultaneous report requests can multiply
this concurrency, so size and tune both clients and servers for the workload.

The shared deployment starts create batches at two; encrypted requisitions
can be large, so operators can lower this to one.
Get requests contain names only, but their responses can still exceed a gRPC
receiver's limit. Adaptive retries shrink oversized batches while preserving
the requested resources; they cannot split an individual resource.

BasicReportsReports also accepts `--max-created-basic-report-age` (default
`1h`). It marks a BasicReport left in CREATED as failed after this age. Set
the threshold above the longest expected synchronous CreateBasicReport call;
this flag does not extend the caller's request deadline.

### Compute BasicReports with TrusTEE v2 multimeasurements

By default, the Reporting public API server computes each BasicReport through a
Report. Two flags on that server move BasicReports to TrusTEE v2
multimeasurements instead:

| Flag | Default | Purpose |
| --- | --- | --- |
| `--multimeasurement-basic-reports-enabled` | `false` | Computes every BasicReport with multimeasurements. |
| `--multimeasurement-basic-reports-measurement-consumer` | none | Resource name of a MeasurementConsumer whose BasicReports are computed with multimeasurements. Can be repeated. |

Roll out per MeasurementConsumer first, by listing it in
`--multimeasurement-basic-reports-measurement-consumer`, then set
`--multimeasurement-basic-reports-enabled` to cover every MeasurementConsumer.
Each listed name must have an entry in `--measurement-consumer-config-file`;
otherwise the server fails to start. The path is chosen when a BasicReport is
created, and a BasicReport keeps that path after a flag change.

Before enabling either flag, deploy:

*   the Kingdom at a release that supports multimeasurements;
*   TrusTEE in the Kingdom and an aggregator Duchy, with its Mill at a release
    that evaluates multimeasurements. See
    [Enabling TrusTEE in Kingdom and Duchy](../operations/enabling-trustee-in-kingdom-and-duchy.md);
*   every DataProvider in the reports, at a release that fulfills
    multimeasurement requisitions;
*   the Reporting jobs at a release that creates and collects the
    multimeasurements of BasicReports.

When a BasicReport requests a breakdown by age, gender, or another demographic,
also request a result group with the same dates, DataProviders, filters, and
metrics but no grouping. For example, request both impressions by age and total
impressions. Use the ungrouped result for the total, because adding up the age
rows can give a different number.

Thresholding can make some counts slightly higher or lower than they would be
without it. For example, if a DataProvider is dropped from only one of the two
totals used to calculate unique reach, the estimate can shift by up to that
DataProvider's reach threshold, before noise.

The shared CMMS Terraform configuration defaults `postgres_instance_tier`
to `db-custom-2-8192` (2 vCPUs and 8 GiB RAM). Existing explicit overrides
remain effective. Large reports
need enough database cache capacity to avoid read-I/O stalls during creation.
Apply the Terraform configuration to change the tier, allowing for the database
restart. Operators should choose capacity for their own workload.

The GCloud internal Reporting server uses a 32-connection pool per replica.
The GKE configuration runs two internal-server replicas, permitting up to 64
pooled connections in steady state and 96 with one rollout surge replica.
Terminating replicas can retain connections while draining; allow additional
headroom for those replicas, schema updates, other applications, and operator
sessions. Check the database's configured connection limit against that total
before increasing replicas or pool size. A disruption budget keeps a serving
replica available during voluntary drains but does not remove this capacity
requirement.

## Customize the K8s secrets

We use K8s secrets to hold sensitive information, such as private keys.

### Certificates and signing keys

First, prepare all the files we want to include in the Kubernetes secret. The
`dev` configuration assumes the files have the following names:

1.  `all_root_certs.pem`

    This makes up the trusted root CA store. It's the concatenation of the root
    CA certificates for all the entities that the Reporting server interacts
    with, including:

    *   All Measurement Consumers
    *   Any entity which produces Measurement results (e.g. the Aggregator Duchy
        and Data Providers)
    *   The Kingdom
    *   The Reporting server itself (for internal traffic)

    Supposing your root certs are all in a single folder and end with
    `_root.pem`, you can concatenate them all with a simple shell command:

    ```shell
    cat *_root.pem > all_root_certs.pem
    ```

    Note: This assumes that all your root certificate PEM files end in newline.

1.  `reporting_root.pem`

    The Reporting server's root CA certificate.

1.  `reporting_tls.pem`

    The Reporting server's TLS certificate.

1.  `reporting_tls.key`

    The private key for the Reporting server's TLS certificate.

1.  `access_tls.pem`

    The Access server's TLS certificate.

1.  `access_tls.key`

    The private key for the Access server's TLS certificate.

In addition, you'll need to include the encryption and signing private keys for
the Measurement Consumers that this Reporting server instance needs to act on
behalf of. The encryption keys are assumed to be in Tink's binary keyset format.
The signing private keys are assumed to be DER-encoded unencrypted PKCS #8.

#### Testing keys

There are some [testing keys](../../src/main/k8s/testing/secretfiles) within the
repository. These can be used to create the above secret for testing, but **must
not** be used for production environments as doing so would be highly insecure.

Generate the archive:

```shell
bazel build //src/main/k8s/testing/secretfiles:archive
```

Extract the generated archive to the `src/main/k8s/dev/reporting_v2_secrets/`
path within the Kustomization directory.

### Measurement Consumer config

Contents:

1.  `measurement_consumer_config.textproto`

    [`MeasurementConsumerConfig`](../../src/main/proto/wfa/measurement/config/reporting/measurement_consumer_config.proto)
    protobuf message in text format.

### Generator

Place the above files into the `src/main/k8s/dev/reporting_v2_secrets/` path
within the Kustomization directory.

Create a `kustomization.yaml` file in that path with the following content,
substituting the names of your own keys:

```yaml
secretGenerator:
- name: signing
  files:
  - all_root_certs.pem
  - reporting_root.pem
  - reporting_tls.key
  - reporting_tls.pem
  - access_tls.pem
  - access_tls.key
  - mc_enc_public.tink
  - mc_enc_private.tink
  - mc_cs_private.der
- name: mc-config
  files:
  - measurement_consumer_config.textproto
```

## Customize the K8s ConfigMap

Configuration that may frequently change is stored in a K8s configMap. The `dev`
configuration uses one named `config-files`.

*   `authority_key_identifier_to_principal_map.textproto`
    *   [`AuthorityKeyToPrincipalMap`](../../src/main/proto/wfa/measurement/config/authority_key_to_principal_map.proto)
*   `open_id_providers_config.json`
    *   [`OpenIdProvidersConfig`](../../src/main/proto/wfa/measurement/config/access/open_id_providers_config.proto)
*   `encryption_key_pair_config.textproto`
    *   [`EncryptionKeyPairConfig`](../../src/main/proto/wfa/measurement/config/reporting/encryption_key_pair_config.proto)
*   `metric_spec_config.textproto`
    *   [`MetricSpecConfig`](../../src/main/proto/wfa/measurement/config/reporting/metric_spec_config.proto)
*   `basic_report_metric_spec_config.textproto`
    *   [`MetricSpecConfig`](../../src/main/proto/wfa/measurement/config/reporting/metric_spec_config.proto)
*   `event_message_descriptor_set.pb`
    *   Serialized Protobuf `FileDescriptorSet` containing Event Message and its
        dependencies.
*   `impression_qualification_filter_config.textproto`
    *   [`ImpressionQualificationFilterConfig`](../../src/main/proto/wfa/measurement/config/reporting/impression_qualification_filter_config.proto)
        *   This is unused if the `basic_reports_enabled` variable was set to
            `false` when generating the Kustomization.

Place these files into the `src/main/k8s/dev/reporting_v2_config_files/` path
within the Kustomization directory.

## Apply the K8s Kustomization

Within the Kustomization directory, run

```shell
kubectl apply -k src/main/k8s/dev/reporting_v2
```

The example Access internal API configuration uses two replicas and a
`PodDisruptionBudget`. It requires two eligible nodes; ensure both replicas are
ready before proceeding.

Now all components should be successfully deployed to your GKE cluster. You can
verify by running

```shell
kubectl get deployments
```

and

```shell
kubectl get services
```

and

```shell
kubectl get cronjobs
```

You should see something like the following:

```
NAME                                             READY   UP-TO-DATE   AVAILABLE   AGE
postgres-internal-reporting-server-deployment    1/1     1            1           254d
reporting-v2alpha-public-api-server-deployment   1/1     1            1           9m2s

```

```
NAME                                  TYPE           CLUSTER-IP     EXTERNAL-IP    PORT(S)          AGE
kubernetes                            ClusterIP      10.16.32.1     <none>         443/TCP          260d
postgres-internal-reporting-server    ClusterIP      10.16.39.47    <none>         8443/TCP         254d
reporting-v2alpha-public-api-server   LoadBalancer   10.16.32.255   34.135.79.68   8443:30104/TCP   8m45s
```

```
NAME                                  SCHEDULE     SUSPEND   ACTIVE   LAST SCHEDULE   AGE
report-scheduling-cronjob             30 6 * * *   False     0        <none>          10m
report-result-post-processor-cronjob  30 7 * * *   False     0        <none>          10m
```

The Halo-managed `Configure Reporting V2` workflow waits up to ten minutes per
deployment, including node provisioning and initialization. If applying the
configuration or waiting for readiness fails, inspect the
`reporting-rollout-diagnostics-<attempt>` artifact for pod states and scheduling
events.

## Appendix

### Configuring the Report Scheduling CronJob

See [Updating Retention Policies](../operations/updating-retention-policies.md)
for an example.

### Configuring potential Direct minimum-threshold correction

The Reporting V2 configuration can identify EDPs whose Direct results may be
minimum-thresholded and supply the bounds used when correcting suppressed
zeros. `_potentialDirectResultMinUsers`,
and `_potentialDirectResultMinImpressions` are conservative upper bounds across
every applicable policy that could have produced a result still awaiting
post-processing. They are not copies of one EDP's current settings.

For EDPs with different policies, configure the greatest applicable value for
each bound. A higher bound can give a suppressed zero less weight during
correction; a lower bound can understate its uncertainty.

For impression correction, the post-processor assumes a maximum average
frequency of 127. This is a correction-model assumption, not an enforced cap on
uncapped Direct impression results.

For single-publisher Direct results, this configuration assumes that DP noise
and minimum thresholding are mutually exclusive. Threshold correction is
applied only to zeros whose reported standard deviation is zero. A nonzero
standard deviation is treated as DP-only and preserved unchanged. Combined DP
and thresholding is tracked in issue #4466.

This correction is limited to single-publisher results. EDPA contribution
suppression in multi-publisher results is tracked in issue #4465. Future
protocol-level TrusTEE aggregate thresholding is tracked separately in issue
#4454.

Use the following rollout order whenever a producer policy changes:

1. Before enabling minimum thresholding for an EDP, add the EDP to
   `_potentialDirectThresholdingEdps` and wait for that configuration to become
   active.
2. Before increasing an EDP threshold, deploy the new correction upper bound
   and wait for that configuration to become active.
3. Deploy the producer policy change.
4. To disable producer thresholding, deploy the producer policy change first.
   Keep the EDP in `_potentialDirectThresholdingEdps` until every result
   produced while thresholding was enabled has been processed or expired, and
   only then remove it.
5. When decreasing a correction upper bound, retain the previous higher value
   until every result produced under the previous policy has been processed or
   expired.

This ordering is required because threshold policy metadata is not persisted
with a result. If a deployment cannot guarantee this ordering and queue-drain
condition, it must not enable corrector-side potential-threshold handling.

### Totals in multimeasurement BasicReports

When `--multimeasurement-basic-reports-enabled` is set, or a
MeasurementConsumer is listed with
`--multimeasurement-basic-reports-measurement-consumer`, its BasicReports are
computed by TrusTEE v2 multimeasurements. A BasicReport computed this way
reports only the groupings its `ResultGroupSpec`s ask for. It does not add a
total across groups.

To get a total, for example impressions across all age and gender groups,
include a `ResultGroupSpec` whose `dimension_spec` has no `grouping`, alongside
the grouped one.

### Troubleshooting

*   `notAuthorized` error

    You see an error that looks something like this:

    ```
    {
      "code": 403,
      "errors": [
        {
          "domain": "global",
          "message": "The client is not authorized to make this request.",
          "reason": "notAuthorized"
        }
      ],
      "message": "The client is not authorized to make this request."
    }
    ```

    Make sure that your Cloud SQL instance has the `cloudsql.iam_authentication`
    flag set to `On`, and that you've followed all the steps for using Workload
    Identity and IAM Authentication. See the
    [Workload Identity](cluster-config.md#workload-identity) section in the
    Cluster Configuration doc.

    If you believe you have everything configured correctly, try deleting and
    recreating the IAM service account for DB access. Apparently there's a
    glitch with Cloud SQL that this sometimes resolves.

### Authentication

The default configuration supports both client certificates (mTLS) and RFC 9068
OAuth 2.0 access tokens. For testing purposes, you can use the
[OpenIdProvider tool](../../src/main/kotlin/org/wfanet/measurement/common/tools)
to generate access tokens.

### Manual testing via CLI

The
[`Reporting`](../../src/main/kotlin/org/wfanet/measurement/reporting/service/api/v2alpha/tools)
CLI tool can be used for manual testing as well as examples of how to call the
API.

### HTTP/REST

The public API is a set of gRPC services following the
[API Improvement Proposals](https://google.aip.dev/). The
`reporting-grpc-gateway` Service exposes a
[gRPC-Gateway](https://grpc-ecosystem.github.io/grpc-gateway/) instance
providing a RESTful HTTP interface. You can call this using any HTTP client
using an access token for authentication.
