# EDP Aggregator Deployment Guide

## Objective

This is the operator-facing guide for deploying the **EDP Aggregator** (EDPA): the
Halo component that lets Event Data Providers (EDPs) hand off encrypted, VID-labeled
impression logs and event-group metadata through a Cloud Storage bucket, and have
requisitions fulfilled by trusted workloads running in Confidential Space
Trusted Execution Environments (TEEs).

It is intended for the **market operator** — the engineers who set up, maintain, and
debug the EDPA infrastructure for a market. It describes every component, the
configuration each one requires, and how that configuration is expressed in
Terraform.

For the EDP-facing side (how a data provider prepares keys, formats data, and
uploads it) see the companion guides:

| Guide | Audience | Purpose |
| --- | --- | --- |
| [Common EDP Onboarding](README.md) | EDP | Complete registration, KMS, workload trust, storage, and campaign setup |
| [Parquet Onboarding](parquet-onboarding.md) | EDP | Upload encrypted pre-labeled reference VIDs for EDPA-managed VID labeling |
| [Already VID-Labeled Onboarding](vid-labeled-onboarding.md) | EDP | Upload encrypted labeled RecordIO and `BlobDetails` sidecars |
| [Impression Deletion Operations](impression-deletion-operations.md) | Operator | Deploy and verify deletion, submit requests, and recover failed work |
| [Metadata Operator Guide](metadata-operator-guide.md) | Operator | RequisitionFetcher + ImpressionMetadata internals, tuning, scaling |
| [Report Debugging Guide](report-debugging-guide.md) | Operator | Trace a report end-to-end and diagnose failures |
| [Reporting Dashboard Deployment](dashboard/deployment-guide.md) | Operator | Deploy the EDPA reporting dashboard |

To validate a deployment, an end-to-end **cloud test** simulates a single-publisher
Reach & Frequency (R&F) measurement. See [Validation](#validation-cloud-test).

## Conventions

This guide uses **generic placeholders**. Substitute your market's real values.
None of the names below are prescriptive — they are only examples.

| Placeholder | Meaning |
| --- | --- |
| `PROJECT_ID` | The operator's GCP project ID |
| `REGION` | Deployment region (e.g. `us-central1`) |
| `EDPA_STORAGE_BUCKET` | Cloud Storage bucket holding EDP data (event groups, requisitions, impressions) |
| `EDPA_CONFIG_BUCKET` | Cloud Storage bucket holding runtime configuration files |
| `VID_MODELS_BUCKET` | (Optional) bucket holding compiled VID model blobs |
| `KINGDOM_PUBLIC_API_TARGET` | Kingdom public API gRPC target, e.g. `v2alpha.kingdom.example.org:8443` |
| `SECURE_COMPUTATION_API_TARGET` | Secure Computation API gRPC target |
| `SECURE_COMPUTATION_CERT_HOST` | DNS name in the Secure Computation API server certificate |
| `CLIENT_CERT_PEM` / `CLIENT_KEY_PEM` | Operator client certificate and private key authorized to call the Secure Computation API |
| `TRUSTED_ROOTS_PEM` | Root certificates used to verify the Secure Computation API |
| `SPANNER_INSTANCE` / `SECURE_COMPUTATION_DATABASE` | Spanner instance and database backing the Secure Computation API |
| `EDPA_METADATA_API_TARGET` | EDP Aggregator (Metadata Storage) API gRPC target |
| `dataProviders/DATA_PROVIDER_ID` | An EDP's `DataProvider` resource name in the Kingdom |
| `<edp-id>` | The per-EDP storage prefix the operator assigns to a data provider |

> This guide does **not** cover the project's CI automation. In production the
> operator owns the infrastructure and applies it directly with Terraform. Every
> value described here is set through **Terraform variables** and the **config
> files** uploaded to `EDPA_CONFIG_BUCKET` — not through any CI-specific mechanism.

---

## Measurement value logging

Halo's Terraform and Kubernetes examples and cloud-test fixtures enable
measurement-value logging by default. The application flags themselves default
to disabled. Markets may want to disable the example settings according to their
data-access and log-retention policies.

| Configuration | Halo example default | How to disable |
| --- | --- | --- |
| ResultsFulfiller in the CMMS Terraform example | `log_measurement_values = true` | Set `log_measurement_values = false` in your Terraform variables. |
| Reporting, EDP simulators, and population fulfillment in the Halo GKE examples | CUE tag `log_measurement_values=true` | Pass `-t log_measurement_values=false` to the CUE renderer, or set the component's `_logMeasurementValues` to `false`. |
| Python report post-processing in the Halo GKE examples | CUE tag `log_noise_correction_values=true` | Pass `-t log_noise_correction_values=false` to the CUE renderer, or set `_logNoiseCorrectionValues` to `false`. |

For workloads deployed from custom configurations, set
`--log-measurement-values=false` and `--log-noise-correction-values=false` on the
applicable processes. Identifiers, stages, verdicts, and failure types remain
available. The impression verifier omits raw impression fields from both sample
and failure logs regardless of the count-logging setting.

The Results Fulfiller's [TrusTEE v2 clipping counter](report-debugging-guide.md#telemetry-metrics-and-traces-check-before-grepping-logs)
is off by default. For an EDP in `UNNOISED` impression-count mode, set
`enable_trus_tee_v2_clipping_metric: true` in the
[EDP's config entry](#edp-config-event_data_provider_configs) after confirming
that the metrics destination is approved for raw impression diagnostics. The
counter requires [`k_anonymity_params`](#resultsfulfiller-parameters). The distinct
VIDs that lost impressions and the total impressions lost in the base vector
must meet `min_users` and `min_impressions`, respectively. This setting is
independent of the measurement-value logging flag.

See [Measurement value diagnostics](/docs/edpaggregator/report-debugging-guide.md#measurement-value-diagnostics)
for the values controlled by each flag. Full gRPC request/response debug logging
has its own setting; markets that disable value logging should review that
setting as well.

## Impression deletion

For setup and day-to-day operation, use the [Impression deletion operations guide](impression-deletion-operations.md).
It covers operator credentials, archive options, and how to submit a deletion.

* <a name="scrubbing-retained-impression-identifiers"></a>[What a deletion changes](impression-deletion-operations.md#what-a-deletion-changes)
* <a name="deploying-the-impression-scrub-worker"></a>[Deploy the deletion worker and API](impression-deletion-operations.md#deploying-the-impression-scrub-worker)
* <a name="verify-deletion-with-synthetic-impressions"></a>[Verify deletion with synthetic impressions](impression-deletion-operations.md#verify-deletion-with-synthetic-impressions)
* <a name="monitor-and-retry-a-deletion"></a>[Monitor and retry a deletion](impression-deletion-operations.md#monitor-and-retry-a-deletion)
* <a name="upgrade-from-the-prerelease-labeled-file-deletion-worker"></a>[Upgrade from the prerelease worker](impression-deletion-operations.md#upgrade-from-the-prerelease-labeled-file-deletion-worker)
* <a name="when-temporary-file-cleanup-is-blocked"></a>[Resolve blocked cleanup](impression-deletion-operations.md#when-temporary-file-cleanup-is-blocked)
* <a name="retiring-a-deletions-planning-records"></a>[Retire planning records](impression-deletion-operations.md#retiring-a-deletions-planning-records)
* <a name="sizing-a-deletion-for-a-48-hour-target"></a>[Size workers for large deletions](impression-deletion-operations.md#sizing-a-deletion-for-a-48-hour-target)

## Architecture

The EDP Aggregator is a distributed system spanning the following Google Cloud
services:

* **Kubernetes (GKE)** — hosts the Secure Computation API and the EDP Aggregator
  (Metadata Storage) API.
* **Spanner** — backing store for the EDP Aggregator (Metadata Storage) API.
* **Confidential VMs (Managed Instance Groups)** — run the ResultsFulfiller TEE
  application, and optionally the VID Labeling TEE applications.
* **Cloud Storage** — the data bucket (EDP inputs + pipeline artifacts) and the
  config bucket.
* **Cloud Functions** — the event-driven and scheduled glue: DataWatcher,
  DataWatcherDelete, EventGroupSync, RequisitionFetcher, DataAvailabilitySync,
  DataAvailabilityCleanup, DataAvailabilityMonitor, plus the VidLabelingDispatcher
  and VidLabelingMonitor (which deploy unconditionally — see
  [Optional: VID Labeling pipeline](#optional-vid-labeling-pipeline)).
* **Secret Manager** — TLS keypairs, root CAs, and per-EDP consent/encryption
  material.
* **Pub/Sub** — work queues that feed the TEE Managed Instance Groups.
* **Cloud Scheduler** — periodic triggers (RequisitionFetcher, DataAvailabilityMonitor).

### Data flow at a glance

```
EDP uploads                          Operator services                     TEE
-----------                          -----------------                     ---
event-groups/*  ── finalize ──► DataWatcher ──► WorkItem ──► EventGroupSync ──► Kingdom public API
                                                                       │
Kingdom requisitions ◄── Cloud Scheduler ──► RequisitionFetcher ──────┘
        writes requisitions/* ──► Secure Computation API ──► Pub/Sub
                                                                  │
edp/<edp-id>/<date>/{impressions,metadata,done}                               ▼
        done ── finalize ──► DataWatcher ──► WorkItem ──► DataAvailabilitySync ──► ResultsFulfiller MIG
                                                    │                    (Confidential Space)
                                                    ▼                         │
                                        EDP Aggregator (Metadata) API ◄───────┘
                                                    │
        blob delete ── delete ──► DataWatcherDelete ──► DataAvailabilityCleanup
```

---

## Component reference

### EDP Aggregator Storage bucket

A Cloud Storage bucket (`EDPA_STORAGE_BUCKET`) that holds all core data inputs:

* **Event Groups** — uploaded by EDPs; an upload triggers registration with the
  Kingdom.
* **Requisitions** — written by the RequisitionFetcher after pulling from the
  Kingdom public API.
* **Impressions and metadata** — uploaded by EDPs; consumed by the ResultsFulfiller
  and by data-availability updates.

The bucket is **private**: only the aggregator service accounts and the
ResultsFulfiller TEE service account may read or write. You may use a single shared
bucket for all EDPs, or one bucket per EDP. With per-EDP buckets, the DataWatcher
needs one trigger per bucket (see [Multiple buckets](#deploying-datawatcher-for-multiple-buckets)).

**Object versioning is enabled** on this bucket, and per-prefix **lifecycle rules**
manage retention — see [Object Lifecycle Management](#object-lifecycle-management)
and [Object Versioning & ImpressionMetadata Cleanup](#object-versioning--impressionmetadata-cleanup).

### Config bucket

A separate Cloud Storage bucket (`EDPA_CONFIG_BUCKET`) that stores the configuration
files Cloud Functions and the ResultsFulfiller read at runtime. It is **not**
accessible to EDPs — only the aggregator service accounts may read it. The operator
uploads the config files here (all are `.textproto` serializations of the config
protos described in [Configuration reference](#configuration-reference-terraform)).

### VID models bucket (optional)

A bucket (`VID_MODELS_BUCKET`) holding the compiled VID model blobs read by the
optional VID Labeling TEE applications. Only required when the VID Labeling pipeline
is enabled (see [Optional: VID Labeling pipeline](#optional-vid-labeling-pipeline)).

### Secret Manager

The operator manages all secrets; EDPs no longer upload their own certificates.
Secret Manager stores root CAs, service-level TLS keypairs, and per-EDP private
material.

**Shared certificates:**

* `securecomputation-root-ca` — root cert for verifying the Secure Computation API.
* `edpa-tee-app-tls-key` / `edpa-tee-app-tls-pem` — TLS keypair used by VID-labeling functions,
  the ResultsFulfiller TEE app, and DataAvailabilitySync to authenticate to the Secure Computation
  API. Signed by `securecomputation-root-ca`.
* `edpa-data-watcher-tls-key` / `edpa-data-watcher-tls-pem` — DataWatcher and
  DataWatcherDelete TLS keypair for the Secure Computation API. Signed by
  `securecomputation-root-ca`.
* `edpa-requisition-fetcher-tls-key` / `edpa-requisition-fetcher-tls-pem` —
  dedicated RequisitionFetcher TLS keypair for the Metadata Storage and Secure Computation APIs.
  Grant this identity only the methods needed by RequisitionFetcher; do not give it the
  DataWatcher private key.
* `edpa-data-availability-tls-key` / `edpa-data-availability-tls-pem` —
  DataAvailabilitySync / DataAvailabilityCleanup TLS keypair for the Metadata
  Storage API. Signed by the Metadata Storage root CA.
* `edpaggregator-root-ca` (Metadata Storage root CA) — root cert for the EDP
  Aggregator (Metadata Storage) API.
* Kingdom / Duchy root CAs — provided as a single **trusted root CA collection**
  used to authenticate the Kingdom public API and the Duchies.

**Per-EDP material** (created and managed by the operator, one set per data provider):

* `<edp-id>-cert-der` — DER-encoded consent-signing certificate.
* `<edp-id>-private-der` — DER-encoded consent-signing private key.
* `<edp-id>-enc-private` — Tink keyset for encrypting ResultsFulfiller outputs.
* `<edp-id>-tls-key` / `<edp-id>-tls-pem` — the EDP's TLS keypair for authenticating
  to the CMMS.

**Meta impression-query credentials** (only when the
[Meta impression-query function](#optional-meta-impression-query-function) is deployed):

* `meta-access-token` — the Meta system-user access token the function sends to the Marketing API.
* `meta-app-secret` — the secret of the Meta app that issued that token, used to sign each call.
  Both must come from the same Meta app.

These names must match the references inside the DataWatcher, RequisitionFetcher, and
`event_data_provider_configs` files. In Terraform they are supplied through the
`edps_certs` map (see [Secrets](#secrets)).

### DataWatcher

A Cloud Function triggered on the `finalized` (object-create) event of the storage
bucket. On each new object it receives the GCS blob URI and consults its config to
decide whether the path matches a watched pattern, which processing flow to activate,
and which downstream API or function to call. It fans every incoming EDP file into
the correct pipeline.

The watched-path types per EDP:

1. **Event group detection** — an event-group blob creates an EventGroupSync WorkItem.
2. **Impressions / data availability** — an external `done` marker creates a DataAvailabilitySync WorkItem.
3. **Raw VID dispatch** — a raw-upload `done` marker creates a dispatch WorkItem on
   `vid-labeling-dispatch-queue`. The worker registers the upload and starts the existing labeling
   pipeline. Routes configure the provider-only `VidLabelingDispatcherParams` template.
   DataWatcher constructs complete `VidLabelingDispatchWorkItemParams` after the storage event
   supplies the exact source identity and recovery authorization. The source is application-owned
   so approved historical recovery can reuse its original generation.

Before introducing a queued route, run Update CMMS with `apply: false` from an
approved current ref that keeps the deployed DataWatcher config path and contents.
Use a published compatible image tag and set only the approved
[operator route](#operator-alert-notifications) in the environment's tfvars.
Review the Terraform plan before applying: it must provision the dispatch queue
and both dispatch policies without uploading a changed DataWatcher config.
After review, stage using the same ref and image tag with `apply: true`.
Verify receipt of a test notification before following the
[VID dispatch migration guide](../operations/migrating-vid-labeling-dispatch.md)
to switch DataWatcher. Choose a window with no raw `done` notifications in flight
and no active healing operation.
For environments already using queued dispatch, verify the existing route without
switching modes.

Requisition blobs are not watched in the recommended configuration. RequisitionFetcher creates
their WorkItems directly after the blob and all associated metadata rows are durable.

Config: [`DataWatcherConfig`](#datawatcher-config-datawatcherconfig).

### DataWatcherDelete

A Cloud Function triggered on the `deleted` event of the storage bucket. It
complements the DataWatcher: when an EDP file is removed, it matches the deleted path
against its config and activates the corresponding cleanup flow — invoking
DataAvailabilityCleanup. Config uses the same `DataWatcherConfig` proto as the
DataWatcher.

### EventGroupSync

A Cloud Function consuming WorkItems created by DataWatcher when a new event-group file is
written. DataWatcher returns after durable task creation. The consumer renews its attempt lease
during the sync, publishes the mapping, and records completion; terminal task redeliveries skip
the sync. Legacy HTTP invocation remains supported.
It registers or updates the EDP's event groups in the Kingdom public API. To onboard
a new EDP, add an `event-groups` watched path in the DataWatcher config and a
per-EDP entry in the EventGroupSync config.

The function lists Kingdom EventGroups once and applies successful changes from the
upload to that snapshot before publishing the Mesos RecordIO mapping at
`event_group_map_blob_uri`. The map includes nondeleted EventGroups returned for the
configured DataProvider and entity types, including groups absent from the upload, and
successfully synchronized input groups. Unrelated concurrent Kingdom changes appear on
the next sync. A failed listing or sync leaves the previous map intact.

Config: [`EventGroupSyncConfigs`](#eventgroupsync-config-eventgroupsyncconfigs).
Deploy the lease-aware control plane and queue registry, then the consumer infrastructure,
then the DataWatcher routes. Drain legacy HTTP deliveries before cutover. See the
[WorkItem deployment instructions](../../src/main/terraform/gcloud/modules/edp-aggregator/README.md#durable-eventgroupsync-workitems)
for invocation IAM, TLS, and task outcome monitoring.

### RequisitionFetcher

A Cloud Function triggered by **Cloud Scheduler**. It retrieves requisitions from the Kingdom
public API, writes each grouped payload to `EDPA_STORAGE_BUCKET`, creates its RequisitionMetadata,
and submits a deterministic WorkItem to the Secure Computation API. Before submission, it records
the WorkItem name and `QUEUED` state on every metadata row in the group. A retry checks for the
deterministic WorkItem before creating it. If ResultsFulfiller exhausts its queue retries, the
control plane leaves the WorkItem `FAILED` for operator investigation; scheduled fetches do not
restart its dead-letter cycle. Rows already in `PROCESSING` remain discoverable for that recovery.

The function runs with `max_instances = 1` and `concurrency = 1`. Halo-managed
environments allow 1,740 seconds for the HTTP request and 1,800 seconds for the
Scheduler attempt. [Cloud Scheduler serializes executions of one job](https://cloud.google.com/scheduler/docs/reference/rest/v1/projects.locations.jobs#Job):
if a scan is still running, the next scheduled start is delayed. The five-minute
schedule therefore keeps small workloads responsive without issuing overlapping
scheduled requests during a longer scan.

Keep the Scheduler attempt deadline above the HTTP timeout. An HTTP timeout ends
the response but does not terminate application work; retries, duplicate deliveries,
and independent test triggers still need idempotent handling. Instance concurrency
alone is not a durable lock. See the [Metadata Operator Guide](metadata-operator-guide.md)
for sizing.

The consecutive report failures rule uses one checkpoint per provider under
`fetcher-monitoring/pass-outcomes/` in that provider's configured
`requisition_storage.gcs.bucket_name` bucket. The checkpoint stores only whether each of the two
latest completed passes had report failures. A clean pass, including an empty pass, breaks the
streak. If writing the checkpoint fails, the Fetcher logs the error and reports a gap. The
alert waits for two observed failing passes after the gap and does not count a first failure more
than 24 hours old. Checkpoint work has a two-second budget per provider pass. Once enabled,
the separate freshness alert covers missing or aborted passes.

Grant the Fetcher service account `storage.objects.get` to read the checkpoint,
`storage.objects.create` to create it, and `storage.objects.update` to update its metadata.
For a custom role, scope these permissions to the checkpoint prefix. The bucket's
**Storage Object Admin** role (`roles/storage.objectAdmin`) also satisfies these requirements
and is already granted by the standard Terraform deployment.

Config: [`RequisitionFetcherConfig`](#requisitionfetcher-config-requisitionfetcherconfig).

### DataAvailabilitySync

A Cloud Function consuming external done-blob WorkItems from DataWatcher and internal
WorkItems created directly by VID Labeler. DataWatcher returns after durable task creation.
External tasks scan the finalized date folder; internal tasks use their raw-upload contract.
Both publish metadata and Kingdom availability under the provider synchronization lease and
record durable attempt completion. External tasks do not update VID Labeler pipeline rows.

External WorkItems retain the metadata and impression object generations finalized by `done`.
These generations come from storage; external writers keep the existing `BlobDetails` format.
Fulfillment rejects an overwritten object instead of following unfinalized contents. Legacy
records without these generations retain current-object reads. Apply the
`add-impression-metadata-blob-generations.sql` migration and deploy the updated metadata service,
DataAvailabilitySync, and fulfillment consumers before enabling external WorkItem routes.
Write a new `done` marker after an intentional overwrite to register the new snapshot.
Gap checks include both configured output prefixes. Legacy HTTP invocation remains supported
for external folders with unversioned metadata; use WorkItems or snapshot-aware replay for
metadata that already has stored generations.
When `event_group_activity_publishing` is configured, the same sync also derives
positive EventGroup activity from the finalized metadata and appends it in the Kingdom.

Config: [`DataAvailabilitySyncConfigs`](#dataavailabilitysync-config-dataavailabilitysyncconfigs).
For historical replay or EventGroup activity backfill, see
[Replay DataAvailabilitySync](../gke/replay-data-availability-sync.md).

### DataAvailabilityCleanup

A Cloud Function invoked by DataWatcherDelete when an impression object is deleted.
Because object versioning is enabled, it checks whether a **live** version of the
object still exists before soft-deleting the `ImpressionMetadata` record:

* Live version still exists → cleanup is skipped, the record stays `ACTIVE`.
* No live version (object permanently deleted) → the record is soft-deleted
  (`state = DELETED`).

See [Object Versioning & ImpressionMetadata Cleanup](#object-versioning--impressionmetadata-cleanup)
for the full event/trigger matrix. Config uses the same `DataWatcherConfig` proto,
matching deletion events.

### DataAvailabilityMonitor

A scheduled Cloud Function (triggered by Cloud Scheduler) that audits impression
data-availability health per model line. Per its config it flags:

* **Stale model lines** — no upload within `max_stale_days` (default 3).
* **Unprocessed `done` blobs** — a `done` blob older than
  `unprocessed_done_threshold` (default 24h) that DataAvailabilitySync never stamped.
* **Unpublished availability** — a `done` blob with a sync-attempt ID whose Kingdom-publication ID
  does not match after `unprocessed_done_threshold`. Markerless legacy folders are not flagged.
* **Spurious deletions** — `ImpressionMetadata` marked deleted while its blob still
  exists on the bucket (enabled when `spurious_deletion_lookback_days > 0`).

For the `gap`, `zero_impression`, `without_done_blob`, `late_arriving`,
`unprocessed_done`, `unpublished_availability`, and `spurious_deletion` statuses,
`edpa.data_availability.date_count` includes
the OpenTelemetry attribute `edpa.data_availability_monitor.data_date=YYYY-MM-DD`. The Google Cloud
OpenTelemetry exporter replaces dots in attribute keys with underscores. Configure Cloud
Monitoring alerts to filter on `edpa_data_availability_monitor_source=monitor` and preserve or
group by `edpa_data_availability_monitor_data_date`,
`edpa_data_availability_monitor_model_line`, and
`edpa_data_availability_monitor_date_status`; `DataAvailabilitySync` emits the same metric without
the data-date label. Aggregating away the data-date label preserves the total count but loses the
date that an operator needs for targeted recovery. Healthy-date and legitimate-deletion count
points omit the data-date label to avoid creating non-actionable per-date series.
For the dedicated spurious-deletion diagnostics, use
`edpa.data_availability.monitor_spurious_deletion_count_by_date` for findings grouped by data date
and `edpa.data_availability.monitor_spurious_deletion_count_without_date` for the latest count of
findings without a determinable date. The older diagnostics are retained for existing queries.

Alert when `edpa.data_availability.noncanonical_spurious_deletion_count` is greater than zero. This
gauge counts spurious deletions whose blob URI does not contain the expected model-line prefix and
`YYYY-MM-DD` folder, so the monitor cannot attach
`edpa_data_availability_monitor_data_date`; inspect the warning logs for the resource names and
blob URIs before attempting manual recovery.
See [Recover missing ImpressionMetadata](../gke/recover-missing-impression-metadata.md) for the
one-day manual Job procedure.

Config: [`DataAvailabilityMonitorConfigs`](#dataavailabilitymonitor-config-dataavailabilitymonitorconfigs).

### ResultsFulfiller (TEE)

The ResultsFulfiller is the trusted workload that fulfills requisitions. It runs as a
**Confidential Space** application on a Managed Instance Group, pulling WorkItems
from a Pub/Sub subscription. Inside the TEE it:

1. Reads the encrypted impressions and the encrypted DEK from storage.
2. Uses the EDP's KMS key (KEK) — via attestation-gated Workload Identity Federation
   — to unwrap the DEK and decrypt the impressions.
3. Computes the requisition result, applies the configured noise / k-anonymity, signs
   the result with the EDP's consent key, and returns it to the CMMS.

Its per-WorkItem parameters are defined in RequisitionFetcher's `work_item_dispatch` configuration
as the versioned `ResultsFulfillerParams` message. RequisitionFetcher validates and
passes that message unchanged as the WorkItem payload; its per-EDP TLS / consent / KMS material is
carried in the `event_data_provider_configs` file. See
[ResultsFulfiller parameters](#resultsfulfiller-parameters) and
[EDP config (event_data_provider_configs)](#edp-config-event_data_provider_configs).

### Secure Computation API

A gRPC service on GKE, reachable from RequisitionFetcher. RequisitionFetcher creates a WorkItem
after the requisition payload and metadata are durable; the API routes WorkItems to the configured
Pub/Sub queues. Enqueuing to a non-configured queue is an error.

The Secure Computation API remains workload-agnostic:

- RequisitionFetcher calls the Requisition Metadata and WorkItems APIs independently.
- The Secure Computation API stores and republishes opaque WorkItem parameters. It does not
  interpret `ResultsFulfillerParams`.
- ResultsFulfiller, not the Secure Computation API, calls the Kingdom Requisition API and the
  Requisition Metadata and Impression Metadata APIs while executing the WorkItem.
- Do not add a Secure Computation API dependency on either metadata service.

### EDP Aggregator (Metadata Storage) API

A gRPC service on GKE, backed by Spanner, that stores impression metadata
(`ImpressionMetadata`) and requisition metadata. The RequisitionFetcher,
DataAvailabilitySync, DataAvailabilityCleanup, and DataAvailabilityMonitor talk to
it. Deployed to GKE with a Spanner database (default name `edp-aggregator`) and an
internal service account bound via Workload Identity.

The Halo-managed GKE configuration runs multiple internal and system API replicas
with PodDisruptionBudgets. Ensure all replicas are ready before proceeding.

### Pub/Sub

Each TEE MIG is fed by a Pub/Sub topic + subscription. The Secure Computation API's
internal service account is granted `roles/pubsub.publisher` on each topic so it can
enqueue WorkItems.

---

## Object Lifecycle Management

Lifecycle rules on `EDPA_STORAGE_BUCKET` automatically delete objects per a retention
policy, so impression data does not accumulate indefinitely. Rules are configured
per **prefix**, so each EDP can have its own retention period. CMMS currently uses 3,650-day
(10-year) defaults for the `vid-labeled-impressions/edp/edp7/` and
`vid-labeled-impressions/edp/edpa_meta/` output roots.

**Markets should adjust retention to their own requirements.** Choose periods that cover the
market's supported measurement and reporting windows and meet its data retention requirements.
Apply the market policy to every external and VID-labeler output prefix by explicitly setting
`retention_days` and, when enabled, `fallback_retention_days`.

The underlying `storage-bucket` module accepts a `lifecycle_rules` list. Each entry
supports:

| Field | Description | Default |
| --- | --- | --- |
| `name` | Identifier for the rule (documentation only) | — |
| `prefix` | Object prefix to match (e.g. `edp/<edp-id>/`) | — |
| `retention_days` | Days after **Custom-Time** (the impression date) before deletion | — |
| `enable_fallback` | Add an age-based safety-net delete rule | `true` |
| `fallback_retention_days` | Days after **upload** before the fallback deletes | `3650` (10y) |

The module emits two rules per entry: a **Custom-Time** delete
(`days_since_custom_time = retention_days`) and, when `enable_fallback` is true, an
**age-based** delete (`age = fallback_retention_days`) as a safety net.

> **Current limitation.** The `edp-aggregator` module does **not** yet expose
> `lifecycle_rules` as an input variable — it sets `versioning_enabled = true` and the
> per-prefix `lifecycle_rules` **inside the module source** (its `edp_aggregator_bucket`
> block). To apply a market's retention policy, edit `lifecycle_rules` in
> [`edp-aggregator/main.tf`](../../src/main/terraform/gcloud/modules/edp-aggregator/main.tf).
> The rule shape below is what the module sets internally:

```hcl
# Set inside the edp-aggregator module's storage-bucket invocation
lifecycle_rules = [
  {
    name                    = "edp-a"
    prefix                  = "edp/<edp-a-id>/"
    retention_days          = 3650 # 10 years
    fallback_retention_days = 3650
  },
  {
    name                    = "edp-b"
    prefix                  = "edp/<edp-b-id>/"
    retention_days          = 730 # 2 years
    fallback_retention_days = 730
  },
]
```

Consider extending the `edp-aggregator` module to surface `lifecycle_rules` (and
`versioning_enabled`) as variables so operators can tune retention without editing
module source.

> GCS lifecycle actions run asynchronously — there is no timing guarantee. Google's
> guidance is not to rely on lifecycle actions occurring within any fixed window; in
> practice evaluation typically runs within hours.

To delete immediately (without waiting for lifecycle rules), permanently delete the
object version — see the next section for why only *permanent* deletion triggers
cleanup.

---

## Object Versioning & ImpressionMetadata Cleanup

Object versioning is **enabled** on `EDPA_STORAGE_BUCKET` (`versioning_enabled = true`)
to avoid a race where overwriting a file would fire both `OBJECT_DELETE` and
`OBJECT_FINALIZE` in parallel. With versioning, an overwrite fires
`OBJECT_ARCHIVE` + `OBJECT_FINALIZE` instead, so DataAvailabilityCleanup is never
triggered by an overwrite.

How GCS events map to cleanup:

| Action | GCS event | Cleanup runs? |
| --- | --- | --- |
| Upload new file | `OBJECT_FINALIZE` | No |
| Overwrite existing file | `OBJECT_ARCHIVE` + `OBJECT_FINALIZE` | No — archive is not watched |
| Delete live object from console (regular view) | `OBJECT_ARCHIVE` | No — becomes noncurrent |
| Delete a specific version by generation number | `OBJECT_DELETE` | Yes |
| Lifecycle rule deletes live object | `OBJECT_ARCHIVE` | No — becomes noncurrent |
| Lifecycle rule deletes noncurrent object | `OBJECT_DELETE` | Yes |

When DataAvailabilityCleanup runs (on `OBJECT_DELETE`, routed via DataWatcherDelete)
it checks whether a live version still exists:

* **Live version exists** (a noncurrent version was deleted) → cleanup is skipped;
  the `ImpressionMetadata` record stays `ACTIVE`.
* **No live version** (the object was permanently deleted) → the record is
  soft-deleted (`state = DELETED`).

Key behaviors to remember:

* Deleting from the regular console view **archives**, it does not permanently
  delete — no `OBJECT_DELETE`, no cleanup.
* Only **permanent** deletion (by generation number, via version history, or via a
  lifecycle rule deleting a noncurrent version) fires `OBJECT_DELETE` and triggers
  cleanup.
* Overwrites are safe — they never trigger cleanup.

Manual permanent deletion (when you cannot wait for lifecycle rules):

```bash
# List all versions of an object (including noncurrent)
gcloud storage ls --all-versions gs://EDPA_STORAGE_BUCKET/path/to/object

# Permanently delete one version by generation number (fires OBJECT_DELETE)
gcloud storage rm gs://EDPA_STORAGE_BUCKET/path/to/object#GENERATION_NUMBER

# Permanently delete all versions (live + noncurrent)
gcloud storage rm --all-versions gs://EDPA_STORAGE_BUCKET/path/to/object
```

---

## Configuration reference (Terraform)

All EDPA configuration is expressed two ways:

1. **Terraform variables** on the `edp-aggregator` module — infrastructure shape
   (buckets, service accounts, cloud-function definitions, MIG sizing, schedulers,
   networking, Spanner).
2. **Config files** (`.textproto`) uploaded to `EDPA_CONFIG_BUCKET` — per-EDP
   behavior read at runtime by the functions and the TEE.

The subsections below list the configuration each component needs. Optional items
are marked; supply only what your deployment requires.

### Storage buckets

```hcl
module "edp_aggregator" {
  source = "../modules/edp-aggregator"

  edp_aggregator_bucket_name      = "EDPA_STORAGE_BUCKET"
  config_files_bucket_name        = "EDPA_CONFIG_BUCKET"
  vid_models_bucket_name          = "VID_MODELS_BUCKET"   # required by the module (see the VID Labeling note)
  edp_aggregator_buckets_location = "REGION"
  # ... (continued below)
}
```

Versioning (`versioning_enabled = true`) and the per-prefix lifecycle rules for
`EDPA_STORAGE_BUCKET` are currently set **inside the module source**, not via an input
variable — see the limitation noted under
[Object Lifecycle Management](#object-lifecycle-management).

### Secrets

Shared certificates are declared as individual variables; each takes a
`{ secret_id, secret_local_path, is_binary_format }` object referencing a Secret
Manager secret:

`edpa_tee_app_tls_key`, `edpa_tee_app_tls_pem`, `data_watcher_tls_key`,
`data_watcher_tls_pem`, `data_availability_tls_key`, `data_availability_tls_pem`,
`requisition_fetcher_tls_key`, `requisition_fetcher_tls_pem`,
`secure_computation_root_ca`, `metadata_storage_root_ca`, `trusted_root_ca_collection`.

Per-EDP material is a **map** keyed by EDP id:

```hcl
edps_certs = {
  "<edp-a-id>" = {
    cert_der    = { secret_id = "<edp-a-id>-cert-der",    secret_local_path = "...", is_binary_format = true }
    private_der = { secret_id = "<edp-a-id>-private-der", secret_local_path = "...", is_binary_format = true }
    enc_private = { secret_id = "<edp-a-id>-enc-private", secret_local_path = "...", is_binary_format = true }
    tls_key     = { secret_id = "<edp-a-id>-tls-key",     secret_local_path = "...", is_binary_format = false }
    tls_pem     = { secret_id = "<edp-a-id>-tls-pem",     secret_local_path = "...", is_binary_format = false }
  }
  # repeat per EDP
}
```

### Cloud Functions

These ten functions are configured through a single `cloud_function_configs` map. The optional
Meta impression-query function is configured separately; see
[Optional: Meta impression-query function](#optional-meta-impression-query-function).
Each entry provides:

| Field | Meaning |
| --- | --- |
| `function_name` | Deployed Cloud Function name |
| `entry_point` | Fully-qualified entry-point class |
| `extra_env_vars` | Comma-separated `KEY=VALUE` environment variables |
| `secret_mappings` | Comma-separated `local_path=secret_id:version` mounts |
| `uber_jar_path` | Path to the function's uber JAR |

```hcl
cloud_function_configs = {
  data_watcher              = { function_name = "...", entry_point = "...", extra_env_vars = "...", secret_mappings = "...", uber_jar_path = "..." }
  data_watcher_delete       = { ... }
  requisition_fetcher       = { ... }
  event_group_sync          = { ... }
  data_availability_sync    = { ... }
  data_availability_cleanup = { ... }
  data_availability_monitor = { ... }
  # Required even for a baseline R&F deployment (deploy unconditionally):
  vid_labeling_dispatcher   = { ... }
  vid_labeling_monitor      = { ... }
  vid_labeling_healing_controller = { ... }
}
```

> The last three entries (`vid_labeling_dispatcher`, `vid_labeling_monitor`, and
> `vid_labeling_healing_controller`) are
> **mandatory** — those functions deploy unconditionally regardless of
> `vid_labeling_workers`. See
> [Optional: VID Labeling pipeline](#optional-vid-labeling-pipeline).

**`extra_env_vars` — the meaningful variables per function** (all functions also take
the standard OpenTelemetry variables `OTEL_SERVICE_NAME`, `OTEL_METRICS_EXPORTER`,
`OTEL_TRACES_EXPORTER`, `OTEL_LOGS_EXPORTER`, `OTEL_METRIC_EXPORT_INTERVAL`):

| Function | Key variables |
| --- | --- |
| `data_watcher` / `data_watcher_delete` | `CERT_FILE_PATH`, `PRIVATE_KEY_FILE_PATH`, `CERT_COLLECTION_FILE_PATH`, `CONTROL_PLANE_TARGET`, `CONTROL_PLANE_CERT_HOST`, `EDPA_CONFIG_STORAGE_BUCKET`, `GOOGLE_PROJECT_ID`, `CONFIG_BLOB_KEY` |
| `requisition_fetcher` | `KINGDOM_TARGET`, `EDPA_CONFIG_STORAGE_BUCKET`, `GOOGLE_PROJECT_ID`, `GRPC_REQUEST_INTERVAL`, `METADATA_STORAGE_TARGET`, `SECURE_COMPUTATION_CONTROL_PLANE_TARGET` |
| `event_group_sync` | `KINGDOM_TARGET`, `KINGDOM_REQUESTS_PER_SECOND` (default `4`), `THROTTLER_MILLIS` (deprecated fallback) |
| `data_availability_sync` | `KINGDOM_TARGET`, `IMPRESSION_METADATA_TARGET` |
| `data_availability_cleanup` | `KINGDOM_TARGET`, `IMPRESSION_METADATA_TARGET` |
| `data_availability_monitor` | `IMPRESSION_METADATA_TARGET`, `EDPA_CONFIG_STORAGE_BUCKET`, `GOOGLE_PROJECT_ID`, `CONFIG_BLOB_KEY` |
| `vid_labeling_dispatcher` | `RAW_IMPRESSION_UPLOAD_TARGET`, `RAW_IMPRESSION_UPLOAD_CERT_HOST` (optional), `CONTROL_PLANE_TARGET`, `EDPA_CONFIG_STORAGE_BUCKET`, `CONFIG_BLOB_KEY` |
| `vid_labeling_healing_controller` | `RAW_IMPRESSION_UPLOAD_TARGET`, `RAW_IMPRESSION_UPLOAD_CERT_HOST` (optional), `CONTROL_PLANE_TARGET`, `EDPA_CONFIG_STORAGE_BUCKET`, `CONFIG_BLOB_KEY`, `DATA_WATCHER_CONFIG_BLOB_KEY`, `HEALING_RETENTION_DAYS`, `HEALING_STALL_MINUTES` |

**`secret_mappings` — path/secret consistency is critical.** Each mounted path must
match, character for character, the path referenced in the corresponding config
file. For example, for the DataWatcher:

| Mounted path | Must equal env var |
| --- | --- |
| `/secrets/key/data_watcher_tls.key` | `PRIVATE_KEY_FILE_PATH` |
| `/secrets/cert/data_watcher_tls.pem` | `CERT_FILE_PATH` |
| `/secrets/ca/secure_computation_root.pem` | `CERT_COLLECTION_FILE_PATH` |

And for the per-EDP TLS material referenced by EventGroupSync / DataAvailabilitySync /
RequisitionFetcher, the mount paths must equal the `cmmsConnection.*` /
`impressionMetadataStorageConnection.*` paths inside the DataWatcher and fetcher
config files. RequisitionFetcher's direct-dispatch `control_plane_connection` uses the dedicated
RequisitionFetcher certificate rather than the DataWatcher identity. Its three paths must match the
mounted `requisition_fetcher_tls_key`, `requisition_fetcher_tls_pem`, and
`secure_computation_root_ca` secrets.

> A region mismatch between a Cloud Function and the endpoint the DataWatcher calls
> (`http_endpoint_sink.endpoint_uri`) causes an HTTP 404 at invocation time. Confirm
> the deployed function URLs match the config.

### Config files (uploaded to `EDPA_CONFIG_BUCKET`)

Each config file is declared as a `{ local_path, destination }` object and uploaded
by the module:

| Variable | Proto message | Consumed by |
| --- | --- | --- |
| `data_watcher_config` | `DataWatcherConfig` | DataWatcher |
| `data_watcher_delete_config` | `DataWatcherConfig` | DataWatcherDelete |
| `requisition_fetcher_config` | `RequisitionFetcherConfig` | RequisitionFetcher |
| `event_group_sync_config` | `EventGroupSyncConfigs` | EventGroupSync |
| `data_availability_sync_config` | `DataAvailabilitySyncConfigs` | DataAvailabilitySync |
| `data_availability_monitor_config` | `DataAvailabilityMonitorConfigs` | DataAvailabilityMonitor |
| `vid_labeling_dispatcher_config` | `VidLabelingConfigs` | VidLabelingDispatcher, VidLabelingHealingController |
| `edps_config` | `EventDataProviderConfigs` | ResultsFulfiller (TEE) |
| `results_fulfiller_event_descriptor` | (serialized event descriptor set) | ResultsFulfiller (TEE) |
| `results_fulfiller_population_spec` | (population spec) | ResultsFulfiller (TEE) |

The exact structure of each is in [Config file formats](#config-file-formats).

### ResultsFulfiller MIG

The ResultsFulfiller queue + Confidential Space worker is one
`requisition_fulfiller_config` object:

```hcl
requisition_fulfiller_config = {
  queue = {
    subscription_name    = "results-fulfiller-subscription"
    topic_name           = "results-fulfiller-queue"
    ack_deadline_seconds = 600
  }
  worker = {
    instance_template_name        = "results-fulfiller-template"
    base_instance_name            = "results-fulfiller"
    managed_instance_group_name   = "results-fulfiller-mig"
    mig_service_account_name      = "results-fulfiller-sa"
    single_instance_assignment    = 1
    min_replicas                  = 1
    max_replicas                  = 10
    machine_type                  = "n2d-standard-8"
    java_tool_options             = "-Xmx..."   # optional
    docker_image                  = "ghcr.io/.../results_fulfiller:<tag>"
    mig_distribution_policy_zones = ["REGION-a", "REGION-b"]
    app_flags                     = ["--log-measurement-values=true", "--flag=value", ...]
  }
}
```

The MIG runs on the `confidential-space` disk image family
(`results_fulfiller_disk_image_family`), on a private subnetwork with Cloud NAT and a
private DNS zone for `*.googleapis.com` (all configurable, see
[Networking](#networking)). The TEE service account is granted `objectViewer` +
`objectCreator` on `EDPA_STORAGE_BUCKET` and `objectViewer` on `EDPA_CONFIG_BUCKET`.

### Schedulers

Five schedulers are configured, each with a `{ schedule, time_zone, name,
function_url, scheduler_sa_display_name, scheduler_sa_description,
scheduler_job_description }` object:

* `requisition_fetcher_scheduler_config` — triggers the RequisitionFetcher. Set the
  interval **greater than** the expected drain time (see
  [RequisitionFetcher](#requisitionfetcher)).
* `data_availability_monitor_scheduler_config` — triggers the DataAvailabilityMonitor.
* `vid_labeling_monitor_scheduler_config` — triggers the VidLabelingMonitor health
  cadence. Required (deploys unconditionally).
* `vid_labeling_dispatch_scheduler_config` — triggers the VidLabelingMonitor dispatch
  cadence. Required (deploys unconditionally).
* `vid_labeling_healing_controller_scheduler_config` — advances approved correction
  plans every five minutes with a 660-second attempt deadline.

### Networking

The module provisions a private subnetwork, a Cloud Router + NAT, and a private DNS
zone so the Confidential VMs reach Google APIs over private paths. Defaults are
provided; override as needed:

`private_subnetwork_name`, `private_subnetwork_network` (default `default`),
`private_subnetwork_cidr_range` (default `192.168.0.0/16`), `private_router_name`,
`nat_name`, `dns_managed_zone_name`.

### Spanner and the Metadata Storage API

* `spanner_instance = { name = "..." }` — existing Spanner instance.
* `spanner_database_name` — defaults to `edp-aggregator`.
* `edp_aggregator_service_account_name` — internal API server SA (bound to the GKE
  service account `internal-edp-aggregator-server` via Workload Identity).
  This identity can consume the VID-labeling and Data Availability dead-letter
  subscriptions and publish to their origin topics for `vid-labeling-heal redeliver-dlq`.
* `edp_aggregator_api_server_ip_address` — optional static IP for the API server.

### Service accounts

One variable per function/worker service account:
`data_watcher_service_account_name`, `data_watcher_trigger_service_account_name`,
`data_watcher_delete_service_account_name`,
`data_watcher_delete_trigger_service_account_name`,
`requisition_fetcher_service_account_name`, `event_group_sync_service_account_name`,
`data_availability_sync_service_account_name`,
`data_availability_cleanup_service_account_name`,
`data_availability_monitor_service_account_name`,
`vid_labeling_healing_controller_service_account_name`, plus
`pubsub_iam_service_account_member` (the Secure Computation control-plane SA granted
publisher on the queues).

Set `terraform_service_account` to the email of the service account running
Terraform. This deployment identity must already have permission to manage
project IAM bindings and Monitoring alert policies; for example,
`roles/resourcemanager.projectIamAdmin` and `roles/monitoring.alertPolicyEditor`,
or equivalent permissions. The module lets it attach MIG service accounts to VMs
and grants a custom role containing only `logging.notificationRules.create`,
`delete`, `get`, `list`, and `update`. These permissions are required by the
failed-cleanup log-based alert in addition to the Monitoring role.

CMMS creates this custom role after its existing role-admin bootstrap, with a
120-second IAM propagation wait. EDPA waits another 120 seconds after granting
the custom role before creating the alert. The waits repeat if their IAM bindings
change; a normal deployment handles this ordering. See the
[module's cleanup alert prerequisites](../../src/main/terraform/gcloud/modules/edp-aggregator/README.md#workitem-delivery).

The module also requires the deployed **function names** for the functions the
DataWatcher / DataWatcherDelete invoke over HTTP (used to grant `run.invoker`):
`event_group_sync_function_name`, `data_availability_sync_function_name`, and
`data_availability_cleanup_function_name`. These must equal the corresponding
`cloud_function_configs.*.function_name` values.

### Optional: VID Labeling pipeline

For routine updates that keep the same VID contracts, use your normal
deployment. If you use the supplied EDP Aggregator Terraform module, it waits
for the required reader revisions before starting or updating VID labeling
worker groups. Follow the maintenance procedure below for the first upgrade to
the new output format. For a network or subnet move, see the
[VID worker group replacement instructions](../../src/main/terraform/gcloud/modules/mig/vid-labeling/README.md#network-and-group-replacement).

#### Pause selected WorkItem TEE apps

If you manage deployments with Terraform, you can pause individual apps in the
EDP Aggregator module by setting `paused_work_item_tee_apps`. Use
`result_fulfiller`, `impression_scrub` where configured, or
`vid_labeling/<worker key>` for an entry in `vid_labeling_workers`.
For example, to pause only the results fulfiller, set
`paused_work_item_tee_apps = ["result_fulfiller"]` and keep
`tee_consumers_enabled = true`.

1. Stop producers from submitting work to the affected queues. For example,
   stop both scheduled and direct RequisitionFetcher invocations if the
   results fulfiller needs an empty queue. Let the workers finish existing
   items and check for unfinished and dead-letter work before proceeding.
2. Plan and apply the pause with your currently deployed versions. Review the
   plan for the selected groups and confirm that it leaves other workers on
   their current versions. Use `terraform output -json paused_work_item_tee_mig_names`
   to identify the groups to check. If you maintain your own root module,
   expose the EDP Aggregator module's `paused_work_item_tee_mig_names` output
   from that root. Verify each group has target size zero,
   has no VM instances, and has stopped autoscaling.
3. Deploy the compatible services and worker revisions in the order required
   by the upgrade. Remove the selected entries and apply when the affected
   apps can safely resume, then re-enable their producers.

Use the coordinated procedure below when the VID labeling change requires
upgrading the shared readers and more than one labeling stage together.

#### Maintenance procedure for the VID labeling upgrade

Use a coordinated maintenance window for the first upgrade to the new
completion, batching, and output contracts. Deploy the metadata services that
report final-shard completion before enabling workers that use it for direct
labeling. Existing uploads have
no persisted batching version, and older readers do not follow the immutable
data URI selected by the new labeled-output sidecar. The output change applies
to both memoized and non-memoized jobs that use the shared VidLabeler.

1. Pause scheduled deployments and wait for any in-progress deployment to
   finish. Confirm a quiet intake window with the affected EDPs, or verify that
   their new VID notifications can be held and replayed. Raw `done` markers are owned
   by the publishers. Stopping workers or observing an empty queue does not
   prevent new intake. Defer new healing and let active healing finish. Keep
   workers running while existing VID work drains.
2. Run `VidLabelingRolloutCheck --mode=MAINTENANCE` for all affected providers
   and VID queues, including dispatch, SubpoolAssigner, VidRankBuilder,
   VidLabeler, and DataAvailabilitySync. It checks the queues, uploads, model
   lines, and healing operations, waits one maximum synchronization-lease
   lifetime plus margin, then checks again. Keep new intake held throughout.
   `DRAINED` is a point-in-time diagnostic.
3. Stop the drained workers and confirm no old VID workers are running.
   Keep intake and healing paused while you deploy and verify the new release.
4. Apply the EDP Aggregator Spanner migration
   [`add-vid-labeling-job-mark-result.sql`](../../src/main/resources/edpaggregator/spanner/add-vid-labeling-job-mark-result.sql)
   in [changelog order](../../src/main/resources/edpaggregator/spanner/changelog.yaml).
   If your deployment runs the internal EDP Aggregator API server's schema
   updater, verify that it applied the migration successfully. Then verify the
   upgraded internal and system EDP Aggregator API servers are ready.
5. Deploy and verify the upgraded readers. Start the new workers only after
   every required reader is serving the intended release and configuration.
   See [Verifying VID reader revisions](#verifying-vid-reader-revisions).
6. Verify a zero-membership upload from the test publisher with
   `VidLabelingRolloutCheck --mode=ZERO_MEMBERSHIP`. Also run
   `VidLabelingPublicationSmoke` on a fresh GCS prefix. It uses synthetic
   impressions and a local test key to verify that two concurrent writers
   produce one winning sidecar and that its selected output is decryptable.
   Release production intake and resume healing after both checks pass.

If no affected EDP uses the shared VidLabeler during the upgrade and no VID
or healing work is outstanding, there is no intake to pause. The schema and
reader-before-writer order still applies. After any new-format output has been
published, keep sidecar-aware readers and compatible writers during recovery
or rollback. Leave intake held if readiness or smoke verification fails.

For the Halo-managed Head environment, wait for any existing deployment to
finish, then manually dispatch **Deploy nightly build** from `main` with
`drain-workers=true`. The workflow stops workers, applies the schema and
updates the servers, then verifies reader revisions during activation. After
deployment, run **Run EDP Aggregator Cloud Test** from `main` with environment
`head` and the **VID labeling rollout smoke** option enabled
([`edpa-cloud-test.yml`](/.github/workflows/edpa-cloud-test.yml)). Its run
summary records the publication result and the exact synthetic upload checked
for completion without ranking. Restore the Head nightly schedule only after
both checks pass. Operators with a separate pipeline can use the steps above
with their own deployment tools.

##### Verifying VID reader revisions

Upgrade these readers together for the deployments that use them:

- DataWatcher and DataWatcherDelete.
- DataAvailabilitySync, DataAvailabilityCleanup, and DataAvailabilityMonitor.
- VidLabelingDispatcher, VidLabelingMonitor, and VidLabelingHealingController.

The supplied EDP Aggregator Terraform module checks these revisions when it
activates VID labeling workers. If you deploy the readers yourself on Google
Cloud, open each second-generation Cloud Function and its backing Cloud Run
service. Confirm the function is active, the service's latest created revision
is ready, and that revision receives 100% of the traffic. Compare the revision's
artifact and configuration to the ones intended for this upgrade. For builds
from the supplied module, verify the revision's `VID_LABELING_READER_RELEASE`
against the release marker computed from the function package and configuration
files. If you build the readers yourself, verify your equivalent artifact and
configuration identifiers on the serving revision. A successful deployment
command alone does not show which revision receives traffic.

##### Running the maintenance checks

Example maintenance preflight (repeat `--data-provider` for every affected EDP
and use the queue names from the deployment registry):

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:VidLabelingRolloutCheck -- \
  --mode=MAINTENANCE --data-provider=dataProviders/edp7 \
  --queue=queues/vid-labeling-dispatch-queue --queue=queues/subpool-assigner-queue \
  --queue=queues/vid-rank-builder-queue --queue=queues/vid-labeler-queue \
  --queue=queues/data-availability-sync-queue \
  --edpa-public-api-target=EDPA_TARGET --control-plane-target=CONTROL_PLANE_TARGET \
  --tls-cert-file=edpa-client.crt --tls-key-file=edpa-client.key \
  --cert-collection-file=edpa-roots.pem \
  --control-plane-tls-cert-file=control-client.crt \
  --control-plane-tls-key-file=control-client.key \
  --control-plane-cert-collection-file=control-roots.pem
```

For zero-membership verification, use the same targets and TLS flags with one
EDP, plus `--done-blob-uri`, `--done-blob-generation`, `--model-line` and
`--expected-shards`. Add `--wait-for-zero-membership` to wait for the upload
within `--timeout-seconds`.

Configure the deployment environment's `VID_LABELING_PUBLICATION_SMOKE_TEST_PREFIX` with a
reserved test prefix, such as `gs://TEST_BUCKET/rollout`. Use credentials scoped to that test
area. The command rejects requests outside the configured bucket and prefix before accessing
storage. With that setting in place, run the smoke under a fresh child prefix:

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:VidLabelingPublicationSmoke -- \
  --project=PROJECT_ID --blob-prefix=gs://TEST_BUCKET/rollout/SMOKE_RUN
```

The module can additionally deploy the memoized VID Labeling pipeline (Phase 0
SubpoolAssigner, Phase 1 VidRankBuilder, Phase 2 VidLabeler) as Confidential Space
TEE apps, plus a VidLabelingDispatcher, VidLabelingMonitor, and
VidLabelingHealingController. VID labeling within
the aggregator is out of scope for the baseline (Phase 1) R&F deployment.

**Important:** only the **Phase 0/1/2 TEE MIGs and their Pub/Sub queues** are gated by
the `vid_labeling_workers` map (which defaults to `{}`). Setting an empty map does
**not** fully disable the pipeline — the **VidLabelingDispatcher** and
**VidLabelingMonitor** and **VidLabelingHealingController** Cloud Functions, their
**three schedulers**, and the **`VID_MODELS_BUCKET`** deploy **unconditionally**, and
their inputs are **required**. Even for a baseline R&F deployment you must therefore
supply:

* `vid_models_bucket_name`;
* the `vid_labeling_dispatcher_*`, `vid_labeling_monitor_*`, and
  `vid_labeling_healing_controller_*` service-account, config, and scheduler variables; and
* `vid_labeling_dispatcher`, `vid_labeling_monitor`, and
  `vid_labeling_healing_controller` entries in
  `cloud_function_configs`.

Leave `vid_labeling_workers = {}` to skip the phase workers/queues; provide worker
entries only once your market has adopted VID labeling.

In both the dispatcher and monitor configs, each `VidLabelingConfig` must declare
`reference_buckets`. List each reference bucket Parquet column by name. Every
listed column must supply only a labeler user ID or fingerprint. Do not use it
for other labeler inputs, event template fields, or entity keys on any of the
provider's model lines. A provider with no reference buckets must set
`reference_buckets {}`.

For example:

```textproto
reference_buckets {
  columns: "bucket_a"
  columns: "bucket_b"
}
```

Pool assignment and VID labeling check every declared reference bucket column
in each input file's schema. Use UTF-8 strings, unsigned 32-bit integers, or
64-bit integers for these columns. Signed 32-bit values remain supported for
other user IDs. Before upgrading, update both config source files and verify
the schemas of retained reference bucket columns. Keep the same column list for
each provider in both files.

The supplied CMMS Terraform deployment puts each config at a Cloud Storage
object name based on its contents. New function versions read the new objects,
while old versions can still start with the previous objects. Terraform keeps
the previous objects for rollback.

If you deploy these functions with a custom configuration, publish the
updated files under new object names first. Set `CONFIG_BLOB_KEY` to the
matching name when deploying each function: use the dispatcher file for the
dispatcher and the VID labeling healing controller, and the monitor file
for the monitor. Keep the old objects so a rollback can restore the old
functions with their config. Older functions reject files containing
`reference_buckets`, and the new dispatcher and monitor require it.

Wait for the updated pool assignment and VID labeling workers to be ready
before accepting uploads that use integer user IDs.

The SubpoolAssigner runner requires `--vid-labeler-queue` in addition to
`--vid-rank-builder-queue`. Set both to their configured Secure Computation queue names. When
all fingerprint shards have succeeded, the worker chooses ranking for nonempty ranked-pool
membership, or normal file-batched VID labeling for empty membership. Ordinary population
routing and uploads with no rows inside the model-line active window can both take the empty
route. The worker publishes every labeling WorkItem before requesting the parent state change.
Its metadata mTLS identity must be permitted to create labeling jobs, and its control-plane
identity must be permitted to publish to the labeling queue.

For releases introducing this route, deploy the metadata services first, then VidLabeler and
VidRankBuilder, and finally SubpoolAssigner with the new queue option. Since stock Terraform
workers share `image_tag`, use prerequisite releases or hold Phase-0 consumption until the
metadata and labeling consumers are ready. Verify ordinary-only and no-active-row uploads
complete their dated availability handoffs, then verify a ranked upload on the same model line.
For rollback, roll back SubpoolAssigner first and remove the new option when invoking an older
binary. Keep the metadata services and VidLabeler until all no-snapshot labeling jobs drain.

The VID-labeling monitor automatically replays a succeeded Phase-0 shard for a stalled
`POOL_ASSIGNING` parent, including a completed upload with no ranked memberships. Recovery
checks explicit Phase-0 completion and every expected shard, then resumes deterministic
labeling-job creation and publication. The monitor retains its three-recovery-attempt limit.
If an upload already exhausted those attempts, inspect the parent and all shard jobs and,
under explicit operator authorization, resubmit the original SubpoolAssigner parameters in a
new WorkItem with a fresh identity on the Phase-0 queue. Queue selection remains automatic;
there is no per-upload recovery queue flag. Preserve the original files, jobs, and WorkItems.
A parent already in `LABELING`, `AVAILABILITY_SYNCING`, `COMPLETED`, or `FAILED` is not reopened
by a late Phase-0 delivery. The healing controller continues to use the same dispatcher and
workers; its approval and fence requirements still apply.

Each `VidLabelingConfig` must set `raw_impressions_blob_prefix` to that DataProvider's dedicated,
bucket-relative raw-only root, without leading or trailing `/` characters. Keep labeled output,
rank-index, and temporary work prefixes outside it. Configured labeled-output descendants are
explicitly excluded from classification, while the storage-config preflight rejects overlapping
raw roots. The daily Monitor lists object metadata below this prefix to detect upload directories
that never reached the metadata service. Its
`staleness_threshold` is also the quiet period before an unfinalized raw directory or late file
becomes alertable.

Set `vid_labeling_healing_labeled_output_object_prefixes` to the bucket-relative
`edp_impression_path` values from `VidLabelingConfigs`, each ending in `/`. The controller can read
the shared EDPA bucket but can delete objects only below these prefixes; its dedicated environment
and secret mapping variables should mount only the metadata and control-plane mTLS identities and
roots.

The module creates alerts for approval pending, stalled controllers, manifest mismatches,
out-of-retention candidates, and plans in `NEEDS_ATTENTION`. Use the
[operator notification route](#operator-alert-notifications) in managed CMMS.
Standalone deployments can use `vid_labeling_healing_alert_notification_channels`
when no shared route is set. Each incident links to inspection or retry steps;
approval is a separate operator decision.

Availability recovery uses the same notification channels. The dispatch and health passes emit
per-DataProvider gauges for pending age, failed execution generations, terminal task
failures, publication silence while work is pending, and incomplete monitoring. Retries preserve
the original labeled done-object creation time and execution history. Publication timestamps are
stored under the `.availability-publication` directory in each contributor's configured output root,
keyed by the full provider and model-line identities, only after a successful Kingdom publication. Failed,
blocked, and no-work executions do not advance them. Before a timestamp exists, publication
silence is measured from the oldest pending done object. Ages and failed execution counts take
the worst pending model line; terminal failures count pending tasks. Idle and empty scans emit zero.

DataAvailabilitySync needs access to create and update these status objects in every configured
source. The managed EDPA bucket's existing object-user grant covers its roots. For additional GCS
buckets, set `data_availability_publication_status_storage_roots` to a map of bucket names to
bucket-relative output-prefix sets; use an empty prefix for a bucket root. Terraform grants the
runtime identity object-user access only below each prefix's `.availability-publication` directory.
Additional buckets must use uniform bucket-level access for these conditional grants. Configure
equivalent status-object write access for non-GCS sources.

The `vid_labeling_availability_alert_thresholds` defaults are 24 hours for pending age, three failed
execution generations, and one hour of publication silence. Terminal failures and monitoring
errors alert at one. Each observed threshold breach is evaluated without an additional retest
window: the ages and execution counts already include the relevant persistence.
Availability policies use the same [operator route](#operator-alert-notifications) as healing.
Verify test receipt before relying on delivery.

With Terraform 1.7 or newer, check the alert policy module without creating cloud resources with
`terraform test` in
`src/main/terraform/gcloud/modules/edp-aggregator-availability-monitoring`. Its mocked-provider tests
verify thresholds, metric filters and notification-channel wiring; they do not verify actual
notification delivery.

#### VID Labeling outbound RPC rate limits

Every VID Labeling process shares four client-side throttlers across its coroutines. The defaults
pace Kingdom reads at **2 QPS** (one call every 500 milliseconds), EDP-Aggregator metadata reads at
**10 QPS** (one call every 100 milliseconds), metadata mutations at **5 QPS** (one call every 200
milliseconds), and Secure Computation `WorkItems`/`WorkItemAttempts` calls at **4 QPS** (one call
every 250 milliseconds). These are per-process limits, not measured downstream capacities or
deployment-wide quotas.

The checked-in topology permits 24 phase-worker VMs, one dispatcher function, one monitor/dispatch
function, one scheduled healing-controller function, one internal API server, and one concurrently
running operator retry process. If every
eligible process saturates a throttle class, the aggregate ceilings are 4 Kingdom RPCs per second
(two functions), 290 metadata reads per second (29 processes), 145 metadata mutations per second
(29 processes), and 116 control-plane RPCs per second (29 processes). These are conservative
per-class envelopes, not per-method bounds: each class contains multiple methods, and each method
has its own caller set. Compare each method's measured traffic and configured server limit before
tuning these values.

The dispatcher, monitor, and healing controller each load one throttler bundle shared by all of
their helpers. Healing metadata pagination, fence/step mutations, and availability WorkItem calls
use the same metadata-read, metadata-write, and control-plane budgets, respectively.

The Terraform module caps the dispatcher, monitor, and healing controller at one instance. Monitor
health requests have a 29-minute function timeout, 2 GiB of memory (and therefore one vCPU), and the
Cloud Scheduler HTTP maximum of 30 minutes; dispatch requests retain their shorter 660-second
deadline. The checked-in Kingdom
`RateLimitConfig` gives each VID Repository method its own 5-QPS average / 20-request burst bucket,
so the two functions' worst-case 4 QPS leaves 20 percent headroom without competing with
ResultsFulfiller, RequisitionFetcher, EventGroupSync, or DataAvailabilitySync in the shared default
bucket. The configured methods are `ModelLines/GetModelLine`, `ModelLines/ListModelLines`,
`ModelRollouts/ListModelRollouts`, and `ModelShards/ListModelShards`; for example:

```textproto
per_method_rate_limit {
  key: "wfa.measurement.api.v2alpha.ModelLines/ListModelLines"
  value {
    maximum_request_count: 20
    average_request_rate: 5
  }
}
```

Both VID Labeling scheduler jobs use a 660-second attempt deadline, retaining 60 seconds of response
headroom beyond the monitor function's 600-second timeout. Legacy HTTP DataWatcher deliveries retain
a 540-second caller timeout and a 480-second dispatcher timeout. Queued dispatch returns after durable
task creation; the worker retains its 480-second timeout.

The dispatcher and monitor accept these optional environment variables:

* `VID_LABELING_KINGDOM_RPC_MIN_INTERVAL`
* `VID_LABELING_METADATA_READ_RPC_MIN_INTERVAL`
* `VID_LABELING_METADATA_WRITE_RPC_MIN_INTERVAL`
* `VID_LABELING_CONTROL_PLANE_RPC_MIN_INTERVAL`

The TEE worker applications accept the corresponding command-line flags
`--kingdom-rpc-min-interval`, `--metadata-read-rpc-min-interval`,
`--metadata-write-rpc-min-interval`, and `--control-plane-rpc-min-interval`. The Secure Computation
internal API server uses the latter three flags for its dead-letter listeners. Values are complete
human-readable durations such as `500ms` or `1000ms` and must be positive.

### Optional: Meta impression-query function

The Meta impression-query function is Meta's `DataProviderImpressionQuery` adapter, built and
published by [edp-components](https://github.com/world-federation-of-advertisers/edp-components).
The ResultsFulfiller calls it to compare its impression count with the count Meta reports.

* **Artifact.** The function is deployed only when `meta_impression_query_uber_jar_path` is set.
  Halo's `terraform-cmms-v2.yml` downloads
  `org.wfanet.measurement.edpcomponents.meta:meta-impression-query` from edp-components' GitHub
  Packages at the version named by `META_IMPRESSION_QUERY_ARTIFACT_VERSION` in the environment's
  `.github/env-configs/<environment>/cmms.json`, and passes the downloaded path to Terraform. Pin
  an immutable version: a release such as `0.4.0`, or `0.0.0-<12-character commit>`. Clearing the
  path removes the standard Results Fulfiller invoker grant, the function's service account, and
  its managed Secret Manager access. The deployed function and its URL remain. To retire it,
  include the function and any additional invoker grants in your deployment cleanup.
* **Secrets.** Create `meta-access-token` and `meta-app-secret` in Secret Manager before deploying.
  They are created outside Terraform, so the credentials never pass through Terraform state, and
  the function reads their `latest` versions as the `META_ACCESS_TOKEN` and `META_APP_SECRET`
  environment variables.
* **Metrics.** Terraform sets the function's `DATA_PROVIDER_NAME` to Meta's `DataProvider`, the
  `meta` entry in the environment's `envs/<environment>/dashboard-config.json`, and grants the
  function `roles/monitoring.metricWriter`. The function labels its `edp_component.*` metrics with
  that `data_provider_name`, and the EDP Component Functions dashboard shows its requests,
  failures, latency, and per-account access.
* **Invoker.** Terraform grants `roles/run.invoker` on this function to the ResultsFulfiller's
  service account, the caller it is deployed for.
* **Deployed test.** Update CMMS runs `meta-impression-query-test.yml` after an apply with tests
  enabled. It runs edp-components' `DeployedFunctionTest`, checked out at the tag or commit of the
  pinned version, against the deployed function as the ResultsFulfiller. Terraform grants its own
  service account `roles/iam.serviceAccountOpenIdTokenCreator` on the ResultsFulfiller's service
  account so the test can mint that identity's ID token. The test target comes from the
  `META_IMPRESSION_QUERY_CONFIG_CONTENT` GitHub environment secret, whose `test` object sets
  `entity_id`, `entity_type`, `start_epoch_seconds`, `end_epoch_seconds`, and
  `expected_impressions`. It is a secret because it names a real campaign and its impression
  count.
  The workflow then checks that the test's requests reached Cloud Monitoring with the labels the
  dashboard uses, and runs the dashboard's account table query, failing if it errors or shows no
  recent access.
* **Media type filters.** Results Fulfiller sends the function an unfiltered query, `true`, when a
  requisition's filter only checks for media types and covers every media type its EventGroups
  declare, as an AMI filter does. It still fulfills the requisition with its own filter, so the
  comparison assumes every impression the `DataProvider` uploads sets one of those media types. Any
  other filter, such as MRC's viewability, is sent unchanged, and the function skips it with
  `FILTER_NOT_SUPPORTED`.
* **Validation cases.** The EDPA reporting integration test's `impression-validation` suite runs
  one ungrouped BasicReport per verdict for the same campaign, from synthetic impressions it writes
  with the campaign's count, a count in the warning band, and a count past the failure band. Each
  run therefore records a `PASS`, a `WARNING`, and a `FAIL` impression validation for Meta's AMI
  requisitions, and the `FAIL` refuses a requisition. In environments that run it, such as head nightly, leave the
  impression validation alerts off or route them to a channel only the team watches, so the run
  does not open incidents every night.

---

## Operator alert notifications

TODO(world-federation-of-advertisers/cross-media-measurement#4912): Configure
approved routes in the managed environments and record test notification receipt.
Track this work in [issue #4912](https://github.com/world-federation-of-advertisers/cross-media-measurement/issues/4912).

The weekly recovery completion check uses the existing recovery errors metric. On CMMS rollback to
a revision without its Terraform descriptor resource, remove that resource from the CMMS Terraform
state before applying the earlier revision so it cannot delete the descriptor:

```sh
terraform state rm module.edp_aggregator.google_monitoring_metric_descriptor.availability_recovery_errors
```

For each CMMS environment, record the team responsible for receiving EDPA alerts.
Set `edpa_operator_alert_route` in that environment's Terraform inputs. Set
`owner` to the responsible team and `channels` to the approved Cloud Monitoring
resource names (`projects/PROJECT/notificationChannels/CHANNEL_ID`). Review the
plan for both DataWatcher triggers, cleanup, VID healing and availability,
queued VID dispatch, and Dashboard Compliance where those policies are deployed.
CMMS reads managed settings from `src/main/terraform/gcloud/cmms/envs/dev.tfvars`,
`head.tfvars`, and `qa.tfvars` in the same directory.

From the repository root, review the saved CMMS plan before applying it:

```shell
terraform -chdir=src/main/terraform/gcloud/cmms show tfplan
```

For each affected alert, compare `notification_channels` with the approved
channel IDs (or confirm the list is empty for an approved opt-out). Check that
existing alert policies are not marked for deletion or replacement. Run this
review against the environment's existing Terraform state before adding a
managed route. To verify the notification channels for every targeted policy using
mocked Terraform plans, run these commands from the repository root:

```shell
terraform -chdir=src/main/terraform/gcloud/cmms init -backend=false
python3 src/test/terraform/gcloud/cmms/edpa_observability_test.py
```

An approved opt-out still needs an `owner` and a nonempty `opt_out_reason`; omit
`channels` for that case. An omitted route preserves the legacy channel inputs
during migration. In particular, opening a Monitoring incident on an unrouted
policy does not notify the operator.

Send a test to each approved route during setup and confirm receipt with the
intended operator. Record the environment, route and owner, linked policy IDs,
test time and receipt evidence in the operator's deployment record. Before a new
queued VID dispatch cutover, the failed-dispatch and retry-exhausted policies
must be deployed on a nonempty approved route with confirmed test delivery.
An opt-out cannot satisfy this prerequisite.

### Impression validation alerts

Results Fulfiller impression validation has four alert policies on the operator route:

| Policy | Severity | Fires when |
|---|---|---|
| `impression_validation_failure` | `ERROR` | A deviation exceeds an EDP's failure band, so a requisition was refused. |
| `impression_validation_warning` | `WARNING` | A deviation exceeds an EDP's warning band. The requisition was fulfilled. |
| `impression_validation_request_errors` | `WARNING` | A call to an EDP's impression query endpoint did not complete, so requisitions were fulfilled without validation. |
| `impression_validation_errors` | `ERROR` | Validation failed unexpectedly, usually from a bug, so requisitions were fulfilled without validation. |

Incidents are grouped by DataProvider. The policies are created disabled and are enabled only
when `edpa_operator_alert_route` sets channels and
`edpa_impression_validation_metric_policies_enabled` is `true`. Set it in an environment after
validation is running there and its metrics appear in Cloud Monitoring. Their metrics appear in Cloud Monitoring only after validation runs for an EDP, so the
policies can be deployed before any EDP enables validation.

Cloud Monitoring is stateful: every mismatch counts toward its policy, but a DataProvider's open
incident notifies once and re-notifies daily, so further mismatches while it is open do not send
separate notifications. An incident closes an hour after the last event.

## Config file formats

All examples use generic placeholders. Each file is uploaded to `EDPA_CONFIG_BUCKET`
as a `.textproto`.

### DataWatcher config (`DataWatcherConfig`)

Proto: `wfa/measurement/config/securecomputation/data_watcher_config.proto`.
A list of `watched_paths`; each has an `identifier`, a `source_path_regex`, and
exactly one sink — either an `http_endpoint_sink` (JSON `app_params`) or a
`control_plane_queue_sink` (typed `Any` `app_params`).

```textproto
# proto-file: wfa/measurement/config/securecomputation/data_watcher_config.proto
# proto-message: wfa.measurement.config.securecomputation.DataWatcherConfig

# 1) Event groups -> EventGroupSync (durable WorkItem)
watched_paths {
  identifier: "event-groups"
  source_path_regex: "gs://EDPA_STORAGE_BUCKET/<edp-id>/event-groups/(.*)"
  control_plane_queue_sink {
    queue: "event-group-sync-queue"
    serialization_key: "event-group-sync:dataProviders/DATA_PROVIDER_ID"
    app_params {
      [type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.EventGroupSyncParams] {
        data_provider: "dataProviders/DATA_PROVIDER_ID"
      }
    }
  }
}

# 2) External data availability -> DataAvailabilitySync (durable WorkItem)
watched_paths {
  identifier: "data-availability"
  source_path_regex: "^gs://EDPA_STORAGE_BUCKET/edp/<edp-id>/model-line/[^/]+/[^/]+/done$"
  control_plane_queue_sink {
    queue: "data-availability-sync-queue"
    serialization_key: "data-availability:dataProviders/DATA_PROVIDER_ID"
    app_params {
      [type.googleapis.com/wfa.measurement.edpaggregator.v1alpha.ExternalDataAvailabilitySyncParams] {
        data_provider: "dataProviders/DATA_PROVIDER_ID"
      }
    }
  }
}
```

Repeat the two watched paths per EDP. The DataWatcherDelete config
(`data_watcher_delete_config`) uses the same proto with a `data-availability-cleanup`
identifier whose `endpoint_uri` points at the DataAvailabilityCleanup function.

### RequisitionFetcher config (`RequisitionFetcherConfig`)

Proto: `wfa/measurement/config/edpaggregator/requisition_fetcher_config.proto`.
One `configs` entry per EDP.

```textproto
# proto-file: wfa/measurement/config/edpaggregator/requisition_fetcher_config.proto
# proto-message: wfa.measurement.config.edpaggregator.RequisitionFetcherConfig
requisition_refusal_duration {
  seconds: 172800  # 48 hours
}
configs {
  data_provider: "dataProviders/DATA_PROVIDER_ID"
  requisition_storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  cmms_connection {
    cert_file_path: "/secrets/cert/<edp-id>_tls.pem"
    private_key_file_path: "/secrets/key/<edp-id>_tls.key"
    cert_collection_file_path: "/secrets/ca/kingdom_root.pem"
  }
  edp_private_key_path: "/secrets/private/<edp-id>_enc_private.tink"
  requisition_metadata_storage_connection {
    cert_file_path: "/secrets/cert_requisition_fetcher/requisition_fetcher_tls.pem"
    private_key_file_path: "/secrets/key_requisition_fetcher/requisition_fetcher_tls.key"
    cert_collection_file_path: "/secrets/ca/cert_metadata_storage/edp_aggregator_root.pem"
  }
  # Required. All newly fetched requisitions use direct dispatch.
  work_item_dispatch {
    # Dedicated namespace for directly dispatched groups. This must be
    # disjoint from every other direct-dispatch prefix in the bucket.
    storage_path_prefix: "<edp-id>/requisitions-v2"
    control_plane_connection {
      cert_file_path: "/secrets/cert_requisition_fetcher/requisition_fetcher_tls.pem"
      private_key_file_path: "/secrets/key_requisition_fetcher/requisition_fetcher_tls.key"
      cert_collection_file_path: "/secrets/ca/securecomputation_root.pem"
    }
    queue: "results-fulfiller-queue"
    results_fulfiller_params {
      data_provider: "dataProviders/DATA_PROVIDER_ID"
      storage_params {
        labeled_impressions_blob_details_uri_prefix: "gs://EDPA_STORAGE_BUCKET"
        gcs_project_id: "PROJECT_ID"
      }
      consent_params {
        result_cs_cert_der_resource_path: "/tmp/edp_certs/<edp-id>_cs_cert.der"
        result_cs_private_key_der_resource_path: "/tmp/edp_certs/<edp-id>_cs_private.der"
        private_encryption_key_resource_path: "/tmp/edp_certs/<edp-id>_enc_private.tink"
        edp_certificate_name: "dataProviders/DATA_PROVIDER_ID/certificates/CERT_ID"
      }
      cmms_connection {
        client_cert_resource_path: "/tmp/edp_certs/<edp-id>_tls.pem"
        client_private_key_resource_path: "/tmp/edp_certs/<edp-id>_tls.key"
      }
      noise_params { noise_type: CONTINUOUS_GAUSSIAN }
      # Optional. Validates impression counts against the EDP's own count. See
      # "Impression validation" below.
      # impression_validation {
      #   endpoint_uri: "https://IMPRESSION_QUERY_ENDPOINT"
      #   warning { threshold_fraction: 0.02 minimum_absolute_deviation: 100 }
      #   failure { threshold_fraction: 0.1 minimum_absolute_deviation: 100 }
      # }
      # Required for each contributor when model_line_cutovers is configured.
      # The prefix is immediately above the model-line directory.
      # model_line_data_sources {
      #   key: "modelProviders/MP/modelSuites/MS/modelLines/HISTORICAL"
      #   value {
      #     blob_uri_prefix: "gs://LEGACY_BUCKET/edp/<edp-id>/legacy-impressions"
      #     valid_end_date { year: 2027 month: 1 day: 3 }
      #   }
      # }
      # model_line_data_sources {
      #   key: "modelProviders/MP/modelSuites/MS/modelLines/REPLACEMENT"
      #   value {
      #     blob_uri_prefix: "gs://VID_LABELER_BUCKET/edp/<edp-id>/vid-labeled-impressions"
      #     valid_start_date { year: 2026 month: 10 day: 5 }
      #   }
      # }
    }
    # Optional report-level model-line cutover.
    # model_line_cutovers {
    #   external_model_line: "modelProviders/MP/modelSuites/MS/modelLines/VISIBLE"
    #   historical_model_line: "modelProviders/MP/modelSuites/MS/modelLines/HISTORICAL"
    #   replacement_model_line: "modelProviders/MP/modelSuites/MS/modelLines/REPLACEMENT"
    #   cutover_date { year: 2026 month: 10 day: 5 }
    #   legacy_required_through_date { year: 2027 month: 1 day: 3 }
    #   maximum_report_duration { seconds: 7776000 } # 90 days
    # }
  }
}
```

`requisition_refusal_duration` bounds how long RequisitionFetcher will attempt to fulfill an
unfulfilled Kingdom Requisition. The field is optional and defaults to 48 hours; when specified it
must be positive. Age is measured from the public Requisition's Kingdom `update_time`, and the
Requisition is refused with `DECLINED` only when it is strictly older than the configured duration.
The exact boundary remains eligible for fulfillment. A Requisition whose `update_time` is absent or
invalid is logged and is not automatically refused because its age cannot be established.

Age-based refusal also applies to Requisitions with existing `STORED`, `QUEUED`, or `PROCESSING`
metadata. RequisitionFetcher refuses the Kingdom Requisition first, which makes the terminal
Kingdom state authoritative even if a ResultsFulfiller worker is already running, and then marks
the matching metadata `REFUSED`. If every metadata member in the group is terminal, the fetcher
generation-fails its WorkItem; otherwise ResultsFulfiller skips terminal Kingdom Requisitions and
continues eligible siblings. Failing a WorkItem fences its control-plane state but does not forcibly
stop an already-running TEE, so the prior Kingdom refusal is the safety boundary. If the Kingdom
refusal races with fulfillment, withdrawal, or another refusal, the fetcher reads the authoritative
Kingdom state and applies the matching local terminal transition. If the Requisition remains
`UNFULFILLED` or its state cannot be resolved, it and its group are excluded from dispatch for the
current run; a later scheduled invocation retries the refusal.

`work_item_dispatch` is required for every configured data provider. RequisitionFetcher writes every
new grouped blob under its `storage_path_prefix` and dispatches it directly. Every direct prefix
sharing a bucket must be disjoint globally: no prefix may equal, contain, or be contained by another
at a path-segment boundary, even when the prefixes belong to different data providers. The fetcher
validates all namespaces before processing any provider. The deprecated top-level
`storage_path_prefix` must remain unset.
RequisitionFetcher also requires
`SECURE_COMPUTATION_CONTROL_PLANE_TARGET` and, when needed,
`SECURE_COMPUTATION_CONTROL_PLANE_CERT_HOST`. The repository's Terraform entry point injects the
target from `secure_computation_public_api_target` and mounts the
`securecomputation-root-ca` secret at `/secrets/secure-computation-ca/secure_computation_root.pem`; each
`control_plane_connection.cert_collection_file_path` must name that mounted path.

The repository's top-level **Update CMMS** workflow is the supported deployment path. Its preflight
validates the exact RequisitionFetcher and DataWatcher configurations committed for the selected
environment before any worker is quiesced. The RequisitionFetcher validation requires a
direct-dispatch block for every configured data provider, a control-plane target, queue, TLS paths,
valid ResultsFulfiller parameters, and disjoint storage prefixes. Do not invoke the child deployment
workflows independently.

A `FAILED` WorkItem is not retried by RequisitionFetcher. Remediate the underlying
failure, then call `RetryWorkItem` explicitly. Upgraded workers renew attempt leases, and the Secure
Computation internal API automatically republishes an attempt after its lease expires.

For rollback, pause the RequisitionFetcher scheduler and disable the WorkItem consumers, then drain
or repair all directly dispatched groups in `STORED`, `QUEUED`, or `PROCESSING`. Restore the
RequisitionFetcher binary and configuration as a unit before resuming the scheduler. Do not remove
`work_item_dispatch` while the new binary is deployed: the field is required.

### Impression validation

The Results Fulfiller can compare each impression requisition's count with the EDP's own count
before fulfilling it. The EDP provides an HTTP endpoint that implements `DataProviderImpressionQuery`
(`wfa/measurement/api/v2alpha/data_provider_impression_query.proto`), and validation for that EDP is
configured in the `impression_validation` block of its `results_fulfiller_params` in the
RequisitionFetcher config. RequisitionFetcher attaches those params to every WorkItem, so each
WorkItem carries the policy it was dispatched with. Deploying an endpoint alone does not enable
validation: an EDP is validated only when its `results_fulfiller_params` include
`impression_validation`.

Fields of `impression_validation` (`ResultsFulfillerParams.ImpressionValidationParams`):

| Field | Required | Default | Meaning |
|---|---|---|---|
| `endpoint_uri` | Yes | | The EDP's endpoint. Must use HTTPS. |
| `warning` | Yes | | Band that records a warning. Fulfillment continues. |
| `failure` | No | Never refuse | Band that refuses the requisition. Each threshold must be at least the `warning` one. |
| `minimum_impression_count` | No | 1000 | EDP count below which the counts are not compared. 0 always compares. |
| `request_timeout` | No | 30 seconds | Timeout of each call to the endpoint. |

A band triggers only when the deviation is strictly greater than both its `threshold_fraction` and
its `minimum_absolute_deviation`. RequisitionFetcher and the Results Fulfiller both reject invalid
values.

The count compared is the requisition's total before any per-user cap, VID sampling, or noise. The
Results Fulfiller sends the entity keys of the requisition's EventGroups, its collection interval,
and its event filter, and authenticates with a Google-issued ID token for its service account, with
the endpoint URI as the audience. The EDP must allow that service account to invoke the endpoint.

Outcomes:

| Outcome | Effect |
|---|---|
| The deviation is within the failure band (`PASSED`, possibly with a warning) | The requisition is fulfilled. |
| The deviation exceeds the failure band (`FAILED`) | The requisition is refused as `UNFULFILLABLE` before its result is published. |
| The EDP skips the query, or its count is below `minimum_impression_count` | The requisition is fulfilled. |
| The call does not complete: a timeout, or an HTTP, authentication, or client error | The error is recorded and logged, and the requisition is fulfilled. |

Roll out the reader before the producer. Deploy Results Fulfiller and RequisitionFetcher versions
that read `impression_validation` first; an older RequisitionFetcher rejects a config containing the
field, and an older Results Fulfiller ignores it. Then add the block to the EDP's
`results_fulfiller_params`.

Operators can follow validation in Cloud Monitoring through the Results Fulfiller's metrics, under
`workload.googleapis.com/`:

| Metric | Labels | Use |
|---|---|---|
| `edp_validation.report_results` | `edp_validation.result` | `PASSED`, `FAILED`, or `SKIPPED` per requisition. A `FAILED` point is a refused requisition. |
| `edp_validation.queries_total` | `edp_validation.data_provider`, `edp_validation.verdict` | Verdicts per EDP. |
| `edp_validation.deviation_fraction` | `edp_validation.data_provider`, `edp_validation.verdict` | How far counts deviate. |
| `edp_validation.skipped_queries` | `edp_validation.data_provider`, `edp_validation.skip_reason` | Skips, by reason. |
| `edp_validation.cf_errors` | `edp_validation.data_provider`, `edp_validation.error_type` | Calls that did not complete, such as `http_403` or a timeout. |

Publisher-specific setup, such as deploying an EDP's endpoint and its credentials, is documented
with the endpoint. For Meta's endpoint, see the
[Meta impression-query function](https://github.com/world-federation-of-advertisers/edp-components/blob/main/src/main/kotlin/org/wfanet/measurement/edpcomponents/meta/README.md)
in edp-components.

### EventGroupSync config (`EventGroupSyncConfigs`)

Proto: `wfa/measurement/config/edpaggregator/event_group_sync_config.proto`.
One `configs` entry per EDP (each `data_provider` must be unique).

```textproto
# proto-message: wfa.measurement.config.edpaggregator.EventGroupSyncConfigs
configs {
  data_provider: "dataProviders/DATA_PROVIDER_ID"
  # Queued GCS sources must be beneath this object's bucket and directory, including subfolders.
  event_groups_blob_uri: "gs://EDPA_STORAGE_BUCKET/<edp-id>/event-groups/event_groups.json"
  event_group_map_blob_uri: "gs://EDPA_STORAGE_BUCKET/<edp-id>/event-groups-map/groups.pb"
  cmms_connection {
    cert_file_path: "/secrets/cert/<edp-id>_tls.pem"
    private_key_file_path: "/secrets/key/<edp-id>_tls.key"
    cert_collection_file_path: "/secrets/ca/kingdom_root.pem"
  }
  event_group_storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  event_group_map_storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  # entity_key_types: ["<type>"]   # optional; default lists only "campaign" entity types
}
```

Set `event_group_reference_id_entity_key_mapping` only when one entity type's
IDs are equivalent to legacy event-group reference IDs. Both
`event_group_reference_id_prefix` and `entity_id_prefix` are optional and are
applied independently; an empty prefix is valid.

Use this rollout order:

1. Configure and deploy the equivalent mapping in `ResultsFulfillerParams` for
   every affected EDP. Its entity type and both prefixes must exactly match the
   EventGroupSync mapping. Leave it enabled while fulfillment must search or
   filter impression history written in either identifier format.
2. Ensure every EventGroupSync input with the mapped entity type supplies both
   a non-blank `event_group_reference_id` and a non-blank `entity_key.entity_id`.
   The two values must be exactly equivalent after prefix conversion.
3. Verify that the deployed RequisitionFetcher supports mixed selectors and
   that every affected EDP's `work_item_dispatch.results_fulfiller_params`
   contains the mapping. With it configured, one requisition may select both
   reference-ID-only and entity-key EventGroups during a batched migration.
   Without it, RequisitionFetcher refuses mixed selections as `UNFULFILLABLE`.
4. Configure and run EventGroupSync with the same mapping, then verify the
   targeted EventGroups retain their resource names and have entity keys.

EventGroupSync uses both supplied identifiers to find and update the existing
EventGroup instead of creating a second resource. It does not derive a missing
identifier. Missing identifiers, prefix mismatches, and non-equivalent values
are skipped and counted by `edpa.event_group.invalid_event_group_failure`.

### DataAvailabilitySync config (`DataAvailabilitySyncConfigs`)

Proto: `wfa/measurement/config/edpaggregator/data_availability_sync_config.proto`.
One `configs` entry per EDP.

```textproto
# proto-message: wfa.measurement.config.edpaggregator.DataAvailabilitySyncConfigs
configs {
  data_provider: "dataProviders/DATA_PROVIDER_ID"
  data_availability_storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  cmms_connection { cert_file_path: "..." private_key_file_path: "..." cert_collection_file_path: "..." }
  impression_metadata_storage_connection { cert_file_path: "..." private_key_file_path: "..." cert_collection_file_path: "..." }
  secure_computation_control_plane_connection { cert_file_path: "..." private_key_file_path: "..." cert_collection_file_path: "..." }
  edp_impression_path: "edp/<edp-id>"
  vid_labeled_impression_path: "vid-labeled-impressions/edp/<edp-id>"  # required when VID labeling is enabled
  # model_line_map { key: "modelProviders/MP/modelSuites/MS/modelLines/INTERNAL" value { model_lines: ["modelProviders/MP/modelSuites/MS/modelLines/EXTERNAL"] } }   # optional
  # error_if_gaps_exist: false   # optional
  # model_line_cutovers {
  #   external_model_line: "modelProviders/MP/modelSuites/MS/modelLines/VISIBLE"
  #   historical_model_line: "modelProviders/MP/modelSuites/MS/modelLines/HISTORICAL"
  #   replacement_model_line: "modelProviders/MP/modelSuites/MS/modelLines/REPLACEMENT"
  #   cutover_date { year: 2026 month: 10 day: 5 }
  #   legacy_required_through_date { year: 2027 month: 1 day: 3 }
  #   maximum_report_duration { seconds: 7776000 } # 90 days
  # }
  # Required for each contributor when model_line_cutovers is configured.
  # model_line_data_sources {
  #   key: "modelProviders/MP/modelSuites/MS/modelLines/HISTORICAL"
  #   value {
  #     storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  #     edp_impression_path: "edp/<edp-id>"
  #   }
  # }
  # model_line_data_sources {
  #   key: "modelProviders/MP/modelSuites/MS/modelLines/REPLACEMENT"
  #   value {
  #     storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  #     edp_impression_path: "vid-labeled-impressions/edp/<edp-id>"
  #   }
  # }
  # event_group_activity_publishing {
  #   market_time_zone { id: "America/New_York" }
  #   event_group_map_blob_uri: "gs://EDPA_STORAGE_BUCKET/<edp-id>/event-groups-map/groups.pb"
  #   event_group_map_storage {
  #     gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" }
  #   }
  # }
}
```

When VID labeling is enabled for a provider, `vid_labeled_impression_path` is required and must
match the dispatcher's and VidLabelingMonitor's output root in the same bucket. Deployment
validation rejects an omitted path. Keep `edp_impression_path` as the external root; the roots
must not overlap. Keep ordinary DataWatcher create routes on the external root; VidLabeler publishes
internal completion WorkItems directly. DataWatcherDelete routes must cover both roots and invoke DataAvailabilityCleanup, which
retains metadata while a live object version exists. Configure a DataAvailabilityMonitor entry for
each root.

Retain the external root to process queued WorkItems and existing uploads at their original paths.
Recovery scans both roots, and replay accepts completion blobs from either root. The configured
VID Labeler root accepts upload-specific `done-<hash>` and legacy `done` markers. External roots
use `done` and snapshot-aware replay. Align each contributor's `model_line_data_sources` path with
its configured external or VID Labeler root. Providers with
VID labeling disabled may omit `vid_labeled_impression_path` and use only `edp_impression_path`.
Upload the matching configuration and deploy the updated availability functions before resuming
VidLabeler output at the new root.

The deployment validator checks HTTP and queued external routes for overlap. Drain active tasks
before migrating dispatcher, monitor, and sync configs together, and keep historical impression
metadata. When `external_impression_path` is empty, external and legacy HTTP syncs use
`edp_impression_path`.

Configure the same cutover in RequisitionFetcher and DataAvailabilitySync. RequisitionFetcher
selects one internal model line from the immutable Report start and persists that choice before
dispatching the first WorkItem. Every later batch and retry for that Report reuses the persisted
choice. Do not enable the cutover until the `ReportRoutingDecision` schema migration is deployed and
pre-cutover WorkItems and unfulfilled Requisitions whose signed MeasurementSpec lacks
`report_interval` have drained.

`maximum_report_duration` must be a positive whole number of days.
`legacy_required_through_date` must be at least `cutover_date + maximum_report_duration`,
ensuring that every Report starting before the cutover can finish on the historical line.

DataAvailabilitySync calculates each published identity from its own required source coverage.
An explicit contributor alias exposes that source's native interval, including synchronized,
finalized zero-impression boundary dates. Missing dates or unfinished completion markers block
the affected identity even if the cutover does not yet require that contributor. A blocked
identity retains its previous interval only while that interval remains valid; healthy identities
can still publish in the same provider-wide replacement.

| Phase | Advertiser-visible legacy identity | Replacement comparison alias |
| --- | --- | --- |
| Before the UTC cutover date | Native historical coverage; a replacement gap does not block valid publication | Native replacement coverage; a historical gap does not block valid publication |
| Cutover through `legacy_required_through_date`, inclusive | Historical and replacement coverage over their cutover-required ranges | Native replacement coverage, independent of historical gaps |
| After `legacy_required_through_date` | Replacement coverage advances the end without new historical uploads; required historical coverage for earlier Reports remains validated | Native replacement coverage, independent of historical gaps |

For example, with a cutover next year and both sources active today, a missing replacement day
blocks its DEV comparison alias while the legacy PROD interval can advance. A missing legacy
day blocks the legacy interval while complete replacement coverage can advance the DEV alias.
During overlap, a missing required day in either source blocks the advertiser-visible projection.
These coverage requirements apply even when `error_if_gaps_exist` is false.

A producer's completion marker counts only after DataAvailabilitySync has persisted that marker's
metadata, or validated a finalized zero-output date; prior Kingdom publication by the contributor
is not required. Each contributor can use a different bucket and path through
`model_line_data_sources`. Replay uses each configured model line's completion semantics,
including shared base paths and separate buckets. DataAvailabilitySync publishes the configured
advertiser-visible identity and explicit aliases; distinct contributor identities remain hidden.
Aliases must be unique to one source and must not name a contributor, a hidden source, or the
cutover's advertiser-visible identity.

#### Compare EDP-labeled and EDPA-labeled impressions before cutover

Use three ModelLines in the same market:

| Identity | Type | Impression source and purpose |
| --- | --- | --- |
| L1 | PROD | EDP-labeled impressions; normal advertiser-visible reporting identity |
| R1 | PROD | EDPA VID-labeling pipeline output; hidden physical replacement source, never selectable for reporting |
| D1 | DEV | Temporary comparison alias of R1; selectable only by an authorized explicit DEV request |

D1 is independent of the L1/R1 cutover relationship. It creates no labeling jobs, impression files,
or ImpressionMetadata of its own. R1 remains PROD so the labeling pipeline can process it; hiding
it is enforced by omitting its native identity from Kingdom's ModelLine-keyed data availability.
For a single participating EDP, omission must hold for that EDP too. Do not rely on another EDP
having no R1 availability to keep it hidden.

1. Create D1 as DEV. D1 and R1 must share the same PopulationSpec, including VID ranges and
   subpopulation attributes, and equivalent event-template descriptors, including referenced
   messages and enums. Create a ModelRollout for D1 covering the comparison interval, using R1's
   compatible ModelRelease/Population; a DEV line without a rollout cannot fulfill population
   requisitions used by Reporting. Before the cutover date, also validate that L1 and R1 have
   matching PopulationSpecs and equivalent descriptors: R1 will serve advertiser-visible L1
   Reports after cutover. Use compatible VID index maps. Configure the dispatcher to
   process only R1 for the comparison; keep D1 out of dispatcher overrides and labeling inputs.

2. Keep the cutover in the future while comparing today's data. Configure the same L1/R1 cutover
   in RequisitionFetcher and DataAvailabilitySync, with L1 as both the external and historical
   identity. Retain both contributor storage roots. Add the availability alias and persistent
   suppression to the affected provider's DataAvailabilitySync configuration. Replace the ID
   placeholders below with full canonical resource names:

   ```textproto
   # In the provider's DataAvailabilitySyncConfig.
   hidden_model_lines: "modelProviders/MP_ID/modelSuites/MS_ID/modelLines/R1_ID"
   model_line_map {
     key: "modelProviders/MP_ID/modelSuites/MS_ID/modelLines/R1_ID"
     value {
       model_lines: "modelProviders/MP_ID/modelSuites/MS_ID/modelLines/D1_ID"
     }
   }
   ```

3. Add the inverse mapping to the provider's ResultsFulfillerParams, including the parameters
   embedded in RequisitionFetcher's `work_item_dispatch` configuration:

   ```textproto
   # In the provider's ResultsFulfillerParams.
   model_line_map {
     key: "modelProviders/MP_ID/modelSuites/MS_ID/modelLines/D1_ID"
     value: "modelProviders/MP_ID/modelSuites/MS_ID/modelLines/R1_ID"
   }
   ```

   Configure D1's model-line information and R1's physical storage root consistently.
   RequisitionFetcher uses this mapping to persist R1 as D1's selected source; ResultsFulfiller
   reads that source. Uploading data or creating availability WorkItems for D1 is unnecessary.
   Deploy fulfillment configuration before enabling D1 availability.

4. Grant the comparison caller `reporting.basicReports.createWithDevModelLine` on the
   MeasurementConsumer, in addition to ordinary BasicReport create/read permissions. With
   permission-valued authorization scopes, include both `reporting.basicReports.create` and
   `reporting.basicReports.createWithDevModelLine` (or an authorized `reporting.*` scope). Create two otherwise-identical BasicReports with the same
   campaign, UTC interval, filters, and metric specifications. Select L1 explicitly for the PROD
   report and D1 explicitly for the DEV report:

   ```textproto
   # Fragment of the DEV CreateBasicReportRequest; preserve the other PROD fields.
   parent: "measurementConsumers/MEASUREMENT_CONSUMER_ID"
   basic_report_id: "replacement-comparison"
   basic_report {
     model_line: "modelProviders/MP_ID/modelSuites/MS_ID/modelLines/D1_ID"
     # Use the same campaign, reporting_interval, filters and result_group_specs
     # as the PROD request, with a distinct basic_report_id.
   }
   ```

   `CreateBasicReportRequest.basic_report.model_line = D1` is required for DEV selection. Automatic selection
   considers eligible PROD identities, so it must choose L1 rather than D1 or R1. A caller without
   the DEV permission cannot explicitly select D1. Use the interval common to L1 and D1
   availability; `report_end` is exclusive and must be the day after the last desired
   reporting day.

5. Verify before comparing results:
   * Kingdom publishes separate availability entries for L1 and D1 and no entry for R1.
   * Both `effective_model_line` values match the explicit requests.
   * RequisitionFetcher persists L1 for the pre-cutover PROD Report and R1 for the DEV Report;
     retries retain these choices.
   * ResultsFulfiller reads EDP-labeled L1 objects for PROD and EDPA-labeled R1 objects for DEV.
   * Reporting creates separate ModelLine-keyed MetricCalculationSpecs, Metrics, and Kingdom
     Measurements. Equal dates and metric specifications must not reuse the PROD computation.
   * An interior missing or unsynchronized R1 date prevents D1 availability from spanning the
     gap while valid pre-cutover L1 coverage can still publish.

6. To roll back comparison access, stop creating D1 Reports and revoke the DEV permission. Drain
   or complete existing D1 Reports and WorkItems before removing fulfillment configuration; their
   persisted routing decisions still select R1. Restore the last known working configuration as a
   unit if routing or descriptor validation fails.

7. To retire D1, remove `R1 -> D1` from DataAvailabilitySync, run synchronization or replay,
   and verify Kingdom no longer exposes D1. After existing Reports and WorkItems drain, remove
   `D1 -> R1` and unused D1 model information from fulfillment configuration, then end
   D1's active period. Retain R1 impressions needed by historical Reports.

Keep R1 in `hidden_model_lines` when moving, replacing, or removing the cutover
configuration, and after D1 retires. Removing that suppression can publish R1 as an ordinary native
PROD identity, making it selectable. Verify that R1 remains absent from every participating EDP's
Kingdom availability after each configuration change.

For cutover-routed groups, ResultsFulfiller verifies every requested UTC event date against the
selected internal line's configured validity window and completion marker. An invalid or
unfinalized date fails fulfillment instead of silently returning a partial result. A finalized date
with no active ImpressionMetadata is valid and contributes zero impressions. DataAvailabilityMonitor
continues to detect spurious soft deletions separately, so a legitimate deletion does not block an
unrelated Report.

`event_group_activity_publishing` is optional. When present, `DataAvailabilitySync`:

* reads the Mesos RecordIO `MappedEventGroup` output produced by `EventGroupSync`;
* joins every entity key in finalized impression metadata to all EventGroups mapped to that key;
* converts each half-open metadata interval to every calendar date containing an included instant
  in `market_time_zone`; and
* appends the resulting `EventGroupActivity` resources without deleting historical activity.

Set `market_time_zone.id` to an IANA Time Zone Database identifier. `UTC` is valid, as are regional
identifiers such as `America/New_York`. Use the market's calendar time zone so intervals that cross
a UTC date boundary are attributed to the market dates they touch. The interval start is inclusive
and its end is exclusive. Legacy intervals with equal bounds are attributed to that instant's date.

Legacy sidecars may instead encode the final included impression timestamp in `end_time`. Replay
and backfill interpret all persisted intervals using the half-open contract. If a legacy end falls
exactly at local midnight, the date starting at that midnight is therefore not recreated. Existing
`EventGroupActivity` resources are append-only and are not deleted. Before replaying legacy metadata
into a target without its historical activities, migrate those intervals to an exclusive end when
the former conservative endpoint-date inclusion must be preserved.

The map join uses entity keys only. A key may map to multiple EventGroups, and keys at any entity
hierarchy level are eligible. Legacy EventGroup reference-ID-only map records are ignored. Keep the
map current: missing map keys and stale EventGroup resources are skipped, logged, and counted by
these metrics, all with a `data_provider_name` attribute:

* `edpa.event_group_activity.map_records_missing_entity_key`
* `edpa.event_group_activity.unmapped_entity_keys`
* `edpa.event_group_activity.event_groups_not_found`

After correcting a missing or stale mapping, use
[Replay DataAvailabilitySync](../gke/replay-data-availability-sync.md) in
`EVENT_GROUP_ACTIVITY_ONLY` mode for the affected completion blobs. This mode reads only active
ImpressionMetadata and does not rewrite metadata or data availability. Publishing is idempotent, so
republishing an EventGroup/date pair does not create a duplicate.

For targeted corrections, `SyncEventGroupActivities` PATCH mode can explicitly append or delete
dates. Do not use its SYNC mode for the same DataProvider: SYNC treats its input as authoritative
and can delete activity appended by `DataAvailabilitySync`. See
[the EventGroupActivity Sync guide](../gke/sync-event-group-activities-deployment.md).

### DataAvailabilityMonitor config (`DataAvailabilityMonitorConfigs`)

Proto: `wfa/measurement/config/edpaggregator/data_availability_monitor_config.proto`.
One `configs` entry per monitored impression path.

```textproto
# proto-message: wfa.measurement.config.edpaggregator.DataAvailabilityMonitorConfigs
configs {
  storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  edp_impression_path: "edp/<edp-id>"
  model_line_configs { model_line: "modelProviders/MP/modelSuites/MS/modelLines/HISTORICAL" }
  max_stale_days: 3                       # optional (default 3)
  time_zone: "UTC"
  data_provider_name: "dataProviders/DATA_PROVIDER_ID"
  impression_metadata_connection { cert_file_path: "..." private_key_file_path: "..." cert_collection_file_path: "..." }
  # spurious_deletion_lookback_days: 7    # optional; > 0 enables the spurious-deletion check
  # unprocessed_done_threshold { seconds: 86400 }   # optional (default 24h)
}
configs {
  storage { gcs { project_id: "PROJECT_ID" bucket_name: "EDPA_STORAGE_BUCKET" } }
  edp_impression_path: "vid-labeled-impressions/edp/<edp-id>"
  model_line_configs { model_line: "modelProviders/MP/modelSuites/MS/modelLines/REPLACEMENT" }
  max_stale_days: 3
  time_zone: "UTC"
  data_provider_name: "dataProviders/DATA_PROVIDER_ID"
  impression_metadata_connection { cert_file_path: "..." private_key_file_path: "..." cert_collection_file_path: "..." }
}
model_line_cutovers {
  external_model_line: "modelProviders/MP/modelSuites/MS/modelLines/VISIBLE"
  historical_model_line: "modelProviders/MP/modelSuites/MS/modelLines/HISTORICAL"
  replacement_model_line: "modelProviders/MP/modelSuites/MS/modelLines/REPLACEMENT"
  cutover_date { year: 2026 month: 10 day: 5 }
  legacy_required_through_date { year: 2027 month: 1 day: 3 }
  maximum_report_duration { seconds: 7776000 }
}
```

For every nonempty DataAvailabilitySync `external_impression_path`, configure the same
`data_provider_name`, storage backend and root, and normalized `edp_impression_path` here.
`data_provider_name` is also required when the spurious-deletion check is enabled.
VidLabelingMonitor retains internal pipeline recovery. DataAvailabilityMonitor may also inspect
internal cutover contributors with the matching data provider ownership.

Configure the same cutover in RequisitionFetcher, DataAvailabilitySync, and
DataAvailabilityMonitor. Monitor both contributing model lines. The replacement line is required
from `cutover_date`; the historical line remains required through
`legacy_required_through_date`. Contributors may be placed in separate `configs` entries so each
uses its own storage client and `edp_impression_path`. Dates outside the configured windows do not
produce cutover alerts.

To enable the spurious-deletion check, set these two fields in the selected `configs` entry:

- `spurious_deletion_lookback_days`: a positive lookback in days. Omit it or set it to zero to
  skip the check. The deleted record's data interval must overlap the lookback.
- `impression_metadata_connection`: the mounted client certificate, private key, and Metadata
  Storage trust bundle paths (`cert_file_path`, `private_key_file_path`, and
  `cert_collection_file_path`). Use the matching `data_provider_name`. The function reads its
  config at startup.

#### Verify the spurious-deletion incident in Dev

1. Deploy the stack to Dev with **Apply the new configuration**. Deploy the same
   `data-availability-monitor` artifact and entry point as a separate, private Dev function for
   this test. Reuse the Dev `IMPRESSION_METADATA_TARGET` and Cloud Monitoring exporter settings.
   Point `EDPA_CONFIG_STORAGE_BUCKET` and `CONFIG_BLOB_KEY` at a temporary config with only the
   synthetic delivery below, using a one-day lookback and UTC. Give its service account access
   to read the config and list and read objects in the synthetic fixture bucket, plus Cloud
   Monitoring metric write access. Grant it `roles/secretmanager.secretAccessor` on the three
   existing Dev secrets (data-availability client certificate, key, and Metadata Storage CA),
   and mount them at the configured paths. Grant the operator `roles/run.invoker` on the
   temporary function's Cloud Run service for authenticated calls.
2. Use the synthetic provider `dataProviders/edpa-scrub-cloud-fixture` and its Dev fixture bucket
   `halo-cmm-dev-edpa-scrub-fixture`. Use impression path `availability-monitor-fixture` and model
   line `modelProviders/scrub-fixture/modelSuites/scrub-fixture/modelLines/spurious-deletion-monitor`,
   separate from the scrub test's model line. Upload a uniquely named disposable file under
   `availability-monitor-fixture/model-line/spurious-deletion-monitor/YYYY-MM-DD/`. Use the
   authorized Dev client to call `AcquireDataAvailabilitySyncLease` with
   `name=dataProviders/edpa-scrub-cloud-fixture/dataAvailabilitySyncLeases/<uuid-v4>` and a
   separate UUIDv4 `request_id`. Call `CreateImpressionMetadata` with the provider as `parent`
   and the returned lease name as `data_availability_sync_lease`. Supply the exact GCS URI,
   file type URL, test model line, interval within the lookback, and synthetic entity key or
   event-group reference. Save the metadata name and etag. Call `ReleaseDataAvailabilitySyncLease`
   with the lease name, lease etag, and a fresh UUIDv4 request ID.
3. Save the existing Dev policy settings, then temporarily enable only **EDPA: Availability
   monitor found spurious deletions**, with no notification channels. Call
   `MarkImpressionMetadataDeleted` with the metadata name and etag. Leave the file in place and
   invoke the temporary function. In Cloud Monitoring, save the `findings` point from
   `edpa.data_availability.monitor_spurious_deletion_check_time` and the open incident link for
   the test delivery.
4. Delete only that file generation and invoke the same function again. Verify that a newer
   `clean` result for the same provider, model line, path, and bucket clears the condition before
   the ten-minute findings window expires. Save the same incident's closed state. Whether the
   trial passes or fails, restore the policy settings. If the test record is still active, mark
   it deleted using its current etag before removing any remaining test file generation. Remove
   the temporary function, config, and access grants.

### EDP config (`event_data_provider_configs`)

Proto: `wfa/measurement/config/edpaggregator/event_data_provider_configs.proto`.
The Results Fulfiller, VID Labeler, VID Rank Builder, and Subpool Assigner
workers read the shared file. It has one `event_data_provider_config` entry
per EDP. The Results Fulfiller rejects duplicate `data_provider` values at
startup.

```textproto
# proto-message: wfa.measurement.config.edpaggregator.EventDataProviderConfigs
event_data_provider_config {
  data_provider: "dataProviders/DATA_PROVIDER_ID"
  # Optional. Set to true to enable TrusTEE v2 clipping telemetry for this EDP.
  # enable_trus_tee_v2_clipping_metric: true
  kms_config {
    kms_type: GCP                                  # or an AWS type; see common onboarding
    kms_audience: "//iam.googleapis.com/projects/EDP_PROJECT_NUMBER/locations/global/workloadIdentityPools/POOL/providers/PROVIDER"
    service_account: "SA_NAME@EDP_PROJECT.iam.gserviceaccount.com"
    kek_uri: "gcp-kms://projects/EDP_PROJECT/locations/global/keyRings/RING/cryptoKeys/KEY"
  }
  tls_config {
    tls_key_secret_id: "<edp-id>-tls-key"   tls_key_local_path: "/secrets/key/<edp-id>_tls.key"
    tls_pem_secret_id: "<edp-id>-tls-pem"   tls_pem_local_path: "/secrets/cert/<edp-id>_tls.pem"
  }
  consent_signaling_config {
    cert_der_secret_id: "<edp-id>-cert-der"        cert_der_local_path: "/tmp/edp_certs/<edp-id>_cs_cert.der"
    enc_private_der_secret_id: "<edp-id>-private-der" enc_private_der_local_path: "/tmp/edp_certs/<edp-id>_cs_private.der"
    enc_private_secret_id: "<edp-id>-enc-private"  enc_private_local_path: "/tmp/edp_certs/<edp-id>_enc_private.tink"
  }
}
```

For an AWS-KMS EDP, prefer `kms_type: AWS_CONFIDENTIAL_SPACE`, which uses the AWS
fields without `kms_audience` or `service_account`. The alternative
`kms_type: AWS` uses a GCP-WIF hop and therefore requires those two GCP fields as
well. Both paths are documented in the
[common onboarding guide](README.md#aws-kms).

The setting controls telemetry only. Leave it absent during the standard image
upgrade. Older worker images reject unknown fields in this shared file, so
upgrade every reader before enabling it. Update the config through its normal
deployment path and restart the Results Fulfiller workers to read the new
setting. Verify the counter in the approved metrics destination after an
eligible fulfillment with clipping. Remove the field before rolling back
any reader to an image that does not recognize it.

### ResultsFulfiller parameters

Each RequisitionFetcher `work_item_dispatch.results_fulfiller_params` field is a versioned
`wfa.measurement.edpaggregator.v1alpha.ResultsFulfillerParams` message. It crosses the Cloud
Function-to-TEE boundary as the WorkItem payload, so RequisitionFetcher validates and passes it
without converting it to a duplicated unversioned wire schema. Beyond the `data_provider`,
`storage_params`, `consent_params`, and `cmms_connection` shown above, it supports:

* `noise_params.noise_type` — `NONE`, `CONTINUOUS_GAUSSIAN`, or
  `DETERMINISTIC_TRUNCATED_LAPLACE` for direct single-EDP results.
* `k_anonymity_params` — `{ min_impressions, min_users, reach_max_frequency_per_user,
  disable_multi_party_frequency_vector_suppression }`; a below-threshold result returns zero unless
  multi-party suppression is disabled as described below. When this is configured,
  `noise_params.noise_type` must be `NONE`.
* `impression_max_frequency_per_user` — direct impression measurements only.
* `model_line_map` — optional external-to-storage model-line remapping. When a cutover's
  historical storage key has no CMMS ModelLine, keep the external line as the map key and set
  its value to the same alias as `historical_model_line`. A conflicting entry is rejected.
  The cutover still selects the storage line using the report start, and each WorkItem carries
  the map in its existing ResultsFulfiller parameters. For example, in
  `work_item_dispatch.results_fulfiller_params`:

  ```textproto
  model_line_map {
    key: "modelProviders/MP/modelSuites/MS/modelLines/visible"
    value: "modelProviders/MP/modelSuites/MS/modelLines/legacy-storage"
  }
  ```

  Without an entry for the external line, ResultsFulfiller looks up `historical_model_line` itself
  in the CMMS ModelLines API. A registered historical CMMS ModelLine does not need an alias entry.
  For a storage-only historical alias, map `external_model_line` to `historical_model_line`;
  otherwise the fulfillment lookup fails with `NOT_FOUND`. Configuration validation checks
  mapping consistency without checking whether the CMMS ModelLines exist.

* `model_line_data_sources` — required for both contributors of a report-level cutover. Use the
  historical alias as the data source key when it is the historical storage key. Completion
  markers and ImpressionMetadata continue to use the storage key selected for the report.
  ResultsFulfiller looks up the external CMMS ModelLine for a mapped historical alias. For a
  replacement it looks up the replacement's own CMMS ModelLine and requires its event template
  version to match the external line.

Deploy ResultsFulfiller with alias support before enabling a `model_line_map` entry for the same
`external_model_line` as a `model_line_cutovers` entry in the upgraded RequisitionFetcher.
Existing WorkItems retry with the map saved in their parameters. RequisitionFetcher expects the
same parameters when it ensures an existing WorkItem. If enabling this configuration changes the
alias map or any other fulfillment parameters, pause new reports for the affected provider.
Under the old configuration, reconcile recoverable groups against the WorkItems that actually
exist, recover any missing group blobs or WorkItems, and let those groups finish with their
original parameters. Stop the old Fetcher before switching the configuration and resuming
intake.

Keep the cutover while new reports on the external line should use replacement routing; if you
remove it and keep the alias map, new reports use the legacy storage source. After retiring the
cutover for new reports, retain the selected sources' storage and fulfillment configuration
while reports with saved `ReportRoutingDecisions` can still create additional
`GroupedRequisitions` or recreate missing group blobs and WorkItems. Keep those alias entries
unchanged, including entries used by legacy reports saved before the cutover. Do not add or
repoint an alias to a former replacement while reports
with saved `ReportRoutingDecisions` selecting that replacement can still create additional
`GroupedRequisitions` or recreate missing group blobs and WorkItems. Those groups must keep
checking the replacement's own CMMS ModelLine.

Keep an alias-aware ResultsFulfiller as long as outstanding or saved reports depend on it. An
older ResultsFulfiller looks up the historical storage alias itself in the CMMS ModelLines API
for cutover groups, and an older RequisitionFetcher rejects a `model_line_map` entry for the
same `external_model_line` as a `model_line_cutovers` entry. Only roll back to those versions
after the affected work has finished and the provider can use a compatible configuration.

* `trustee_params.kek_uri_to_key_name` — required for TrusTEE support; maps an input
  KEK URI to a re-encryption key in the same GCP key ring or AWS account and region
  (see the EDP-side
  [TrusTEE section](README.md#configure-trustee-if-enabled)).
* `multi_party_config.supported_noise_types` — restricts accepted noise mechanisms
  for HMSS / TrusTEE requisitions.
* `k_anonymity_params.disable_multi_party_frequency_vector_suppression` — when `true`, the EDPA
  does not apply `k_anonymity_params` to HMSS or TrusTEE v1 frequency-vector contributions. Direct
  results remain thresholded, and TrusTeeV2 remains thresholded in its attested computation. The
  default is `false`, preserving existing behavior. Enable this only where downstream noise is much
  greater than the configured thresholds.

* `event_group_reference_id_entity_key_mapping` — optional equivalence between
  legacy event-group reference IDs and one entity-key type. Presence enables
  lookup and filtering through both representations, and permits mixed
  reference-ID-only and entity-key selectors in a requisition when included in
  the RequisitionFetcher's dispatched params. Its two prefixes are
  independent and optional; leave either blank when that representation is
  unprefixed.
* `whole_blob_entity_types` — entity types whose `BlobDetails.entity_keys` group
  is guaranteed to list every ID at that level in the blob. If a requisition
  selects every ID in a listed group, ResultsFulfiller accepts the entire blob,
  including records without `entity_keys`. Only list types that are truly
  exhaustive: listing a partial type can silently include unmatched impressions
  and overcount. This is also the whole-blob path for data whose sidecar has been
  backfilled with entity keys while its impression records remain in the legacy
  format.

---

## Deployment

For the VID Labeling release upgrade, see the
[v0.5.53 migration guide](vid-labeling-migration-v0.5.53.md).

### Prerequisites

* A GCP project with billing, and the GKE, Spanner, Cloud Functions, Cloud Run,
  Eventarc, Pub/Sub, Secret Manager, Confidential Computing, Cloud KMS, and Cloud
  Scheduler APIs enabled.
* An existing Spanner instance.
* A deployed Kingdom cluster (the EDPA services authenticate against the Kingdom
  public API).
* Container images for the Secure Computation API, the EDP Aggregator (Metadata
  Storage) API, and the ResultsFulfiller TEE app, published to your registry.
* All shared and per-EDP secrets created in Secret Manager.

### Step 1 — Storage buckets

Create `EDPA_STORAGE_BUCKET` and `EDPA_CONFIG_BUCKET` (and `VID_MODELS_BUCKET` if
using VID Labeling). The module creates them from the `*_bucket_name` variables with
versioning + lifecycle rules on the data bucket.

#### Deploying DataWatcher for multiple buckets

The DataWatcher needs **one trigger per bucket**. With a single shared bucket, the
default single-trigger deployment is enough. For per-EDP buckets:

1. Deploy the DataWatcher without triggers.
2. Add one Eventarc trigger per bucket (each on the `finalized` event, targeting the
   same function).
3. Verify all triggers exist and point at the function.

### Step 2 — Deploy infrastructure with Terraform

Invoke the `edp-aggregator` module with the variables described in
[Configuration reference](#configuration-reference-terraform). The module provisions
the buckets, secrets, all Cloud Functions and their IAM, the ResultsFulfiller queue +
MIG, the schedulers, networking, the Spanner database, and the Metadata Storage API
service account, and uploads every config file to `EDPA_CONFIG_BUCKET`.

When VID dispatch metrics are created or changed, Terraform uses `gcloud` to
check that the metrics are visible in Cloud Monitoring before creating or updating
the alerts. On the Terraform runner, authenticate `gcloud` as the deployment
identity and ensure it has `monitoring.metricDescriptors.get` on the project.

```bash
terraform init
terraform plan
terraform apply
```

For Requisition Fetcher freshness in the Overview dashboard, derive
`edpa_fetcher_data_providers` from the same config you
deploy. From the repository root, set `CONFIG_DIR` to the directory with the two
deployed configs and `SECURE_COMPUTATION_PUBLIC_API_TARGET` to the deployed public
API target, then run:

```bash
FETCHER_MONITORING_DIR=$(mktemp -d)
bazelisk run \
  //src/main/kotlin/org/wfanet/measurement/edpaggregator/deploy/gcloud/requisitionfetcher:ValidateRequisitionFetcherConfig \
  -- \
  --requisition-fetcher-config="$CONFIG_DIR/requisition-fetcher-config.textproto" \
  --data-watcher-config="$CONFIG_DIR/data-watcher-config.textproto" \
  --control-plane-target="$SECURE_COMPUTATION_PUBLIC_API_TARGET" \
  --data-providers-output="$FETCHER_MONITORING_DIR/providers"
jq -Rn '{edpa_fetcher_data_providers: [inputs]}' \
  < "$FETCHER_MONITORING_DIR/providers" > "$FETCHER_MONITORING_DIR/fetcher.tfvars.json"
```

In the Terraform root, include `-var-file="$FETCHER_MONITORING_DIR/fetcher.tfvars.json"`
when saving the plan and apply that saved plan. If you wrap the module in your own
Terraform root, declare `edpa_fetcher_data_providers` as a `set(string)` input and
forward it to the module. Set `edpa_fetcher_freshness_wait_minutes` in your deployment
variables to change the wait for both the alert and Overview. If you resume Cloud Scheduler through
Terraform outside **Update CMMS**, include one `-replace` per configured provider when planning the
resume, for example `-replace='module.edp_aggregator.time_static.edpa_fetcher_provider_enabled["dataProviders/ID"]'`
(adjust the address for your Terraform root). This gives each provider a full new grace window.
Terraform requires the derived list when enabling the dashboard. An explicitly empty
list is valid if the deployed config has no providers.

Both GKE services are populated by applying a K8s **Kustomization** generated from
[CUE](https://cuelang.org/) via Bazel. The `src/main/k8s/dev` configuration is a
usable base — substitute your own values. The steps below are one valid path; adjust
region, names, and sizing to your environment.

### Step 3 — Deploy the Secure Computation API on GKE

This service must be reachable from the DataWatcher. It assumes a Kingdom cluster is
already deployed (see [`docs/gke/kingdom-deployment.md`](../gke/kingdom-deployment.md)).

1. **Build and push the container images** (see
   [Build and push the container images](../gke/kingdom-deployment.md#build-and-push-the-container-images-optional)).
2. **Generate the Kustomization** (substitute your values):

   ```bash
   bazel build //src/main/k8s/dev:secure_computation.tar \
     --define google_cloud_project=PROJECT_ID \
     --define spanner_instance=SPANNER_INSTANCE \
     --define container_registry=ghcr.io \
     --define image_repo_prefix=IMAGE_REPO_PREFIX \
     --define image_tag=IMAGE_TAG
   ```

   Extract the archive to a secure, persistent directory (you add secrets to it next).
3. **Customize the K8s secrets.** Place these files in
   `src/main/k8s/dev/secure_computation_secrets/`:
   * `all_root_certs.pem` — the trusted root CA store: the concatenation of the root
     CAs of every entity the server talks to (Measurement Consumers, result
     producers, and the Kingdom). If your root certs end in `_root.pem` and each
     ends with a newline: `cat *_root.pem > all_root_certs.pem`.
   * `secure_computation_root.pem`, `secure_computation_tls.pem`,
     `secure_computation_tls.key` — the server's root CA and TLS keypair.
   * `data_watcher_tls.pem` / `data_watcher_tls.key` — the DataWatcher's TLS keypair
     (signed by `securecomputation-root-ca`).
   * `edpa_tee_app_tls.pem` / `edpa_tee_app_tls.key` — the ResultsFulfiller TEE app's
     TLS keypair.

   > Repo [testing keys](https://github.com/world-federation-of-advertisers/cross-media-measurement/tree/main/src/main/k8s/testing/secretfiles)
   > exist for test environments only — never use them in production.
4. **Customize the ConfigMap (`config-files`).** Place `queues_config.textproto`
   (message `QueuesConfig`, proto
   `wfa/measurement/config/securecomputation/queues_config.proto`) in
   `src/main/k8s/dev/secure_computation_config_files/`. **This file is required** —
   the server is started with `--queue-config=.../config-files/queues_config.textproto`
   and will not start without it. It declares each work queue and the WorkItem params
   type it accepts. At minimum it must include the ResultsFulfiller queue; add the VID
   Labeling queues only if that pipeline is enabled:

   ```textproto
   # proto-message: wfa.measurement.config.securecomputation.QueuesConfig
   queueInfos {
     queue_resource_id: "results-fulfiller-queue"
     app_params_type_url: "type.googleapis.com/wfa.measurement.securecomputation.controlplane.v1alpha.WorkItem.WorkItemParams"
   }
   ```

   Every `queue_resource_id` here must match the `control_plane_queue_sink.queue`
   values in the DataWatcher config and the Pub/Sub topics created by Terraform.
5. **Apply** and verify:

   ```bash
   kubectl apply -k src/main/k8s/dev/secure_computation
   kubectl get deployments
   kubectl get services
   ```

#### Rolling out durable WorkItem publication

The repository's top-level **Update CMMS** workflow is the supported upgrade path. Ordinary
compatible upgrades use rolling updates with `drain-workers=false` (the default). They leave the
fetcher scheduled and keep WorkItem publication and consumers enabled. Before Kingdom's rollout,
a targeted Terraform apply prepares its node pool and schema-read permission, with their
infrastructure dependencies, so incoming CPU requests fit and the index readiness check is authorized.
The full Terraform apply remains after the API rollouts, before updating workers. Ordinary upgrades do not wait for
the thirty-minute maintenance window.

Before changing a deployment, both modes validate the RequisitionFetcher and DataWatcher
configuration, including direct-dispatch namespace exclusion and required control-plane settings.
Kingdom index readiness is checked after the data server's startup migrator applies numbered
schema changes and its rollout completes, before downstream deployments proceed. Configure Kingdom
allows up to thirty minutes for the data-server rollout, with a thirty-five-minute Kubernetes
progress deadline; other API rollout waits remain five minutes. These are maximum allowances, not
fixed waits, and do not enable maintenance draining. An environment-scoped concurrency lock prevents
two Update CMMS runs from interleaving.

For an incompatible upgrade requiring coordinated shutdown, select `drain-workers=true` in
**Update CMMS**. Do not invoke child deployment workflows independently; doing so bypasses its
worker-quiescence barrier.

Before starting the workflow, schedule a
[Cloud Monitoring snooze](https://docs.cloud.google.com/monitoring/alerts/snooze)
for the planned dead-letter consumption pause. For each affected **EDPA work queue** alert policy,
use its full policy resource name and the exact ID of its dead-letter subscription. Create one
snooze per policy, starting before the listener is paused and ending at a fixed time after it is
expected to resume:

```bash
gcloud monitoring snoozes create \
  --project="$PROJECT_ID" \
  --display-name="EDPA rollout: $DLQ_SUBSCRIPTION_ID" \
  --criteria-policies="$QUEUE_ALERT_POLICY" \
  --criteria-filter='resource.labels.subscription_id="'"$DLQ_SUBSCRIPTION_ID"'"' \
  --start-time="$START_TIME" \
  --end-time="$END_TIME"
```

Set `QUEUE_ALERT_POLICY` to `projects/PROJECT_ID/alertPolicies/POLICY_ID` and use
RFC 3339 timestamps for `START_TIME` and `END_TIME`, with a duration in whole minutes.
Use the dead-letter **subscription ID**,
not the topic, work subscription, or full subscription resource name. Keep the policy and filter
together: an unfiltered snooze would also suppress queue age and new dead-letter arrivals.
The filtered snooze prevents new matching 30-minute depth incidents and closes existing matching
ones. Queue age and new dead-letter arrival incidents can still open on the work subscription
where configured. The separate VID dispatch WorkItem retry-exhaustion
policy is outside the snooze. Confirm the snooze is active before the listener is paused.
It expires automatically; use **End now** if the listener resumes early and the snooze is still
active. If the rollout slips, reassess whether a new bounded window is needed.

Before relying on this procedure for a rollout, verify it in Dev against isolated test
subscriptions and an enabled copy of the queue policy. Keep the test dead-letter subscription
nonempty for at least 30 minutes during the snooze and confirm no depth incident opens. Cross the
queue age threshold and cause a new dead-letter arrival on the work subscription; verify those
incidents open where configured. Keep the depth condition met through expiry and confirm it can
open an incident again. Record the policy, subscription IDs, and incident and expiry times.

The opt-in maintenance workflow performs the following order:

1. After image publication and configuration validation, pause the Requisition Fetcher scheduler.
   If an existing freshness policy is enabled, start a three-hour Cloud Monitoring snooze
   before pausing; the Terraform service account needs `roles/monitoring.snoozeEditor` for that
   step. Record the confirmed pause time. Control-plane and Terraform preparation count toward
   the full thirty-minute Scheduler attempt window.
2. Roll `secure-computation-internal-api-server` and
   `secure-computation-public-api-server` with WorkItem publication, legacy reconciliation, and
   dead-letter consumption paused. The APIs remain available to producers and existing workers;
   transactions continue creating durable outbox rows without publishing them.
3. Apply Terraform with every WorkItem-consuming TEE managed instance group disabled. This removes
   its autoscaler, sets its target size to zero, and writes a process-level consumption gate into
   the replacement instance template so a surge instance cannot pull work while quiescing.
4. Wait for ResultsFulfiller, SubpoolAssigner, VidRankBuilder, and VidLabeler MIGs to become stable,
   then verify that each has target size zero and no remaining instances. Wait only the remaining
   part of the RequisitionFetcher maintenance window before rolling Kingdom. For an initial deployment,
   Terraform creates the scheduler paused and the full window starts after that apply.
5. Roll Kingdom, then roll the Secure Computation APIs again with WorkItem publication,
   reconciliation, and dead-letter consumption enabled. The DLQ listener defers a delivery while a
   current-generation WorkItem still has a valid leased attempt; otherwise it terminalizes the
   exhausted WorkItem.
6. Roll every EDP Aggregator/Requisition Metadata API deployment and wait for completion.
7. Apply Terraform again with RequisitionFetcher and WorkItem TEE consumers enabled. This recreates
   the TEE autoscalers, changes both process-level gates to enabled, and starts only the new worker
   version.
8. Continue the remaining deployment and tests normally.

The Fetcher freshness rule and Overview use the same validated provider list and
`edpa_fetcher_freshness_wait_minutes` setting. A completed empty pass resets the clock.
If deployed, the dashboard continues to show freshness during the pause. Resuming Scheduler starts
a full new window; an apply while Scheduler is already enabled preserves the clock. For manual
deployments, see [the Terraform setup](#step-2--deploy-infrastructure-with-terraform).

If the workflow started a snooze, activation requires at least 30 minutes left on it.
A successful resume ends the snooze; a failed rollout leaves it to expire at its original
deadline. Retries cannot extend it. If less than 30 minutes remain, start a new coordinated
rollout after it expires. A rollout without a snooze skips these checks.

If the workflow fails after pausing RequisitionFetcher but before the final Terraform apply, leave
RequisitionFetcher and any quiesced TEE consumers paused and rerun the complete **Update CMMS**
workflow with `drain-workers=true`. Do not enable a TEE MIG
independently. Do not manually scale the API deployments to zero: their manifests do not
explicitly restore replica counts, so manual scaling can leave them stopped.

DataWatcher and Pub/Sub remain running during maintenance. The workflow pauses the RequisitionFetcher
Cloud Scheduler job early and Terraform keeps it paused during preparation. The thirty-minute
allowance is measured from the confirmed pause, with preparation time deducted. It does not prove
that every fetcher handler has stopped: HTTP timeouts do not terminate application work, and direct
triggers bypass Scheduler. Avoid direct triggers during maintenance. An incompatible upgrade also
requires confirming active fetches have ended; the timer alone cannot establish that. Automated
admission blocking and active-handler verification are tracked in
[#5210](https://github.com/world-federation-of-advertisers/cross-media-measurement/issues/5210).

Unclaimed messages remain queued and must not be drained. Old
and new API replicas may overlap in the first Kubernetes rolling update while old TEE workers are
still running. Publication and legacy reconciliation are disabled on every new internal API replica
during that rollout, preventing a new replica from introducing duplicate legacy deliveries. After
the first API rollout completes, the workflow stops every TEE consumer before enabling publication.
Compatibility and automatic recovery cover producer traffic during that interval:

* The publication runner continuously finds every `QUEUED` WorkItem whose generation has not been
  scheduled, creates a missing outbox row, and records the scheduled generation in the same
  transaction. Continuous reconciliation also repairs WorkItems committed by an old API replica
  after a newer publication runner has started.
* DataWatcher derives a stable WorkItem ID from the watched-path identifier, object URI, and GCS
  generation. It uses `EnsureWorkItem`, validates an existing item when falling back to an older
  API, and returns transient dispatch failures to Eventarc so the same event is retried.
* Dead-letter consumption is paused before old workers stop. After the zero-instance barrier, a
  current-generation DLQ delivery with an active unleased or expired attempt atomically fails that
  attempt and the WorkItem. A DLQ delivery for an active leased attempt is NACKed without mutation
  so the live worker retains ownership. A `QUEUED` delivery that exhausted its Pub/Sub delivery
  budget before any attempt was created is terminalized. Pub/Sub's delivery-attempt counter and
  dead-letter policy are the sole automatic retry limit.
* A lease-capable worker that receives a redelivery for an unleased active attempt atomically fails
  that legacy attempt and creates its new leased attempt at the same WorkItem generation. The MIG
  barrier makes this safe by proving that no old TEE instance remains before new workers start.
* Existing generation-less WorkItems and queue messages are treated as generation 1. New clients
  always send the expected execution generation; an explicitly supplied value below 1 is invalid.
  Generation checks make repeated terminalization idempotent and prevent stale ordinary and
  dead-letter deliveries from changing replacement executions.

No subscription drain, database snapshot, active-attempt query, or migration-time
`FailWorkItemAttempt`/`RetryWorkItem` call is required. New WorkItem creation, `EnsureWorkItem`, and
`RetryWorkItem` maintain the publication-generation marker and outbox transactionally. Every retry
must include the generation the operator inspected, so a delayed or replayed request cannot retry a
later execution. The
publisher deletes the outbox row only after Pub/Sub acknowledges the message. This reuses the
existing WorkItems RPCs, queues, topics, subscriptions, and DLQs. The Secure Computation API remains
workload-agnostic: it stores and republishes opaque WorkItem parameters and does not call the
Requisition Metadata or Impression Metadata APIs.

#### Secure Computation API memory

The development Secure Computation internal API requests and limits 1 GiB of
container memory, with a 64M Java heap and an explicit 128M Java direct-buffer
limit. Size the container for the complete instrumented JVM: heap, class metadata,
compiled code, buffers, thread stacks, and other native allocations. A direct-buffer
limit does not bound total process memory.

An `OOMKilled` termination with exit code 137 indicates a container memory kill.
It can occur with free Java heap and without a Java `OutOfMemoryError` or heap dump.
Identify the affected container and its termination time before changing memory
settings; internal and public API containers have separate budgets.

Compare `kubernetes.io/container/memory/used_bytes` and
`kubernetes.io/container/memory/limit_bytes` with `workload.googleapis.com/jvm.memory.used`
by memory pool and `workload.googleapis.com/jvm.thread.count`. Container measurements
include memory outside those JVM pools. Observe startup, warm idle operation, and
sustained creation/publication across the configured queues when choosing a budget.
Check the memory trend and restart count after the workload finishes.

For a deeper JVM allocation breakdown, start a diagnostic JVM with
`-XX:NativeMemoryTracking=summary`. Using JDK diagnostic tools with access to attach
to that process, take a baseline after warmup and compare it after the workload:

```bash
jcmd JVM_PID VM.native_memory baseline
jcmd JVM_PID VM.native_memory summary.diff scale=MB
```

Native Memory Tracking requires startup configuration and has overhead; enable it
for a profiling session. Its totals do not include every allocation made by
third-party native libraries, so compare them with container memory as well.

#### Recovering after correcting a queue mapping

When the publisher cannot resolve a WorkItem's queue, it deprioritizes that pending publication so
it cannot block healthy work. After correcting the Secure Computation API queue mapping, wait for
the publication deferral interval to expire (one minute by default). If an affected WorkItem does
not resume automatically, call `RetryWorkItem` for that WorkItem. The targeted attempt bypasses
priority order while still respecting an active publication lease:

```bash
grpcurl -cert CLIENT_CERT_PEM -key CLIENT_KEY_PEM -cacert TRUSTED_ROOTS_PEM \
  -authority SECURE_COMPUTATION_CERT_HOST \
  -d '{"name":"workItems/WORK_ITEM_ID","expectedWorkItemGeneration":"GENERATION"}' \
  SECURE_COMPUTATION_API_TARGET \
  wfa.measurement.securecomputation.controlplane.v1alpha.WorkItems/RetryWorkItem
```

#### Recovering an abandoned running WorkItem

Workers created after this rollout renew their active attempt lease. If a worker exits or can no
longer reach the control plane, the lease expires after five minutes by default. Pub/Sub redelivers
the same WorkItem generation, and `CreateWorkItemAttempt` atomically fails the expired attempt and
creates its replacement. A late heartbeat or completion from the abandoned worker is rejected
because its attempt is no longer authoritative.

A lease-capable worker that catches a retryable workload failure marks its exact attempt `FAILED`
and NACKs the original delivery. If the failure RPC cannot be confirmed, it still NACKs. The
redelivery creates the next attempt at the same WorkItem generation. A non-retryable workload
failure uses generation-fenced `FailWorkItem` and ACKs only after terminal failure is durable.
Pub/Sub owns retry timing, approximate delivery-attempt counting, and dead-letter forwarding;
attempt history is diagnostic and does not control retry policy. The deprecated
`max_work_item_attempts` and `dead_letter_queue_resource_id` queue fields are ignored by the new
retry path.

An attempt created by an old worker has no lease. After the workflow's MIG quiescence barrier, the
stopped worker's Pub/Sub delivery is either redelivered to a new lease-capable worker or is handled
by the upgraded DLQ listener. Main-queue takeover fails the exact unleased attempt and creates the
replacement leased attempt in one Spanner transaction without advancing the WorkItem generation.
DLQ handling atomically fails the unleased attempt and WorkItem. Both paths are automatic and
generation-fenced. A leased active attempt is never replaced by a duplicate delivery; the worker
retains that delivery, with its acknowledgment deadline extended, until the active attempt becomes
terminal or its lease can be replaced.

#### Monitoring active attempts

Alert on expired leased attempts and on unleased `ACTIVE` attempts. A new worker normally replaces
either kind of abandoned attempt when Pub/Sub redelivers the WorkItem after the automated
quiescence step. Either result remaining for
more than a short grace period needs investigation:

```bash
gcloud spanner databases execute-sql SECURE_COMPUTATION_DATABASE \
  --instance=SPANNER_INSTANCE \
  --project=PROJECT_ID \
  --sql='SELECT W.WorkItemResourceId,
      A.WorkItemAttemptResourceId,
      A.LeaseExpirationTime,
      A.CreateTime
    FROM WorkItemAttempts AS A
    JOIN WorkItems AS W USING (WorkItemId)
    WHERE A.State = 1
      AND (A.LeaseExpirationTime IS NULL
        OR A.LeaseExpirationTime < CURRENT_TIMESTAMP())
    ORDER BY A.LeaseExpirationTime, A.CreateTime'
```

`WorkItemAttempt.State.ACTIVE` is stored as `1`. Workers retry transient lease, completion, and
failure RPC errors with bounded backoff. A redelivered message resolves an expired or legacy
unleased attempt transactionally with a concurrent renewal or completion. Investigate an active
attempt that does not receive a replacement delivery after lease expiry. Use generation-fenced
`RetryWorkItem` only for explicit operator-authorized recovery after ordinary Pub/Sub delivery is
no longer available.

### Step 4 — Deploy the EDP Aggregator (Metadata Storage) API on GKE

Backed by the Spanner database created in Step 2, with the internal service account
bound via Workload Identity.

1. **Build and push the container images.**
2. **Generate the Kustomization:**

   ```bash
   bazel build //src/main/k8s/dev:edp_aggregator.tar \
     --define google_cloud_project=PROJECT_ID \
     --define spanner_instance=SPANNER_INSTANCE \
     --define container_registry=ghcr.io \
     --define image_repo_prefix=IMAGE_REPO_PREFIX \
     --define image_tag=IMAGE_TAG
   ```
3. **Customize the K8s secrets.** Place these in
   `src/main/k8s/dev/edp_aggregator_secrets/`:
   * `all_root_certs.pem` — as in Step 3 (`cat *_root.pem > all_root_certs.pem`).
   * `metadata_storage_root.pem` — the Metadata Storage server's root CA.
   * `secure_computation_root.pem` — the Secure Computation server's root CA.
   * `edp_aggregator_tls.pem` / `edp_aggregator_tls.key` — the Metadata Storage
     server's TLS keypair.
   * `requisition_fetcher_tls.pem` / `requisition_fetcher_tls.key` — the
     RequisitionFetcher's TLS keypair.
   * `edpa_tee_app_tls.pem` / `edpa_tee_app_tls.key` — the ResultsFulfiller TEE app's
     TLS keypair.
   * `data_availability_tls.pem` / `data_availability_tls.key` — the
     DataAvailabilitySync's TLS keypair.
4. **Apply** and verify:

   ```bash
   kubectl apply -k src/main/k8s/dev/edp_aggregator
   kubectl get deployments
   kubectl get services
   ```

---

## Validation (cloud test)

An end-to-end cloud test simulates a single-publisher R&F measurement and exercises
the full pipeline: event-group sync → requisition fetch → impression upload →
data-availability → ResultsFulfiller → result returned to the CMMS.

### Prerequisites

1. **Register a `DataProvider`** in the Kingdom (see the Kingdom deploy tools).
2. **Set up the data provider's KMS + Workload Identity Provider** (see the
   [common EDP onboarding guide](README.md#3-set-up-kms-and-workload-trust)).
3. **Upload the config files** to `EDPA_CONFIG_BUCKET`.
4. **Generate and encrypt synthetic data** with the data provider's KMS using the
   `GenerateSyntheticData` CLI, e.g. (generic values):

   ```bash
   bazel --host_jvm_args=-Xmx20g run \
     //src/main/kotlin/org/wfanet/measurement/loadtest/edpaggregator/tools:GenerateSyntheticData -- \
     --edp-name=<edp-id> \
     --config-file=impression_test_data_config.textproto \
     --kms-type=GCP \
     --kek-uri=gcp-kms://projects/EDP_PROJECT/locations/global/keyRings/RING/cryptoKeys/KEY \
     --output-bucket=EDPA_STORAGE_BUCKET \
     --scheme=gs:// \
     --event-message-type-url=type.googleapis.com/<your.event.Message> \
     --model-line=modelProviders/MP/modelSuites/MS/modelLines/ML \
     --create-done-blobs
   ```

   `--edp-name`, `--config-file`, `--kek-uri`, and `--model-line` are required.
   `--kek-uri` is the data provider's KEK. The event-group reference id, population
   spec, and data spec are **not** CLI flags — they are fields of the
   `ImpressionTestDataConfig` textproto passed via `--config-file`
   (`eventGroupReferenceId`, `populationSpecResourcePath`, `dataSpecResourcePath`).
   `--create-done-blobs` writes the `done` marker in each date directory so the
   pipeline picks up the data.

   Labeled impressions, metadata, and done marker uploads use generation
   preconditions so the GCS SDK can retry transient upload errors. A concurrent
   change to the same blob fails the upload instead of overwriting that change.
   Run only one generator for a given output path at a time.

### Cloud test steps

The test walks through: (1) event-group creation, (2) upload of the event group to
the bucket, (3) creating a measurement request, (4) triggering the RequisitionFetcher
to pull the new requisitions, (5) storing requisitions and their metadata, then creating a WorkItem
via the Secure Computation API, (6) the Secure
Computation API persists the WorkItem in Spanner and publishes to Pub/Sub, (7) the
ResultsFulfiller (a Pub/Sub subscriber) processes the WorkItem and fulfills the
requisitions against the Kingdom, and (8) evaluating the results. Confirm the run
produces the expected reach & frequency for the simulated publisher.

### Confidential Space debugging

The production SEV Confidential Space image type does **not** support container
logging. For troubleshooting an EDP's attestation/decryption, use a debug image:

1. Set the disk image family to `confidential-space-debug` (via
   `results_fulfiller_disk_image_family`) instead of `confidential-space`.
2. Add the MIG instance metadata `tee-container-log-redirect = "true"`.

The debug image also requires the EDP's Workload Identity Provider to **omit** the
`'STABLE' in assertion.submods.confidential_space.support_attributes` clause (a debug
image is not `STABLE`). Never use a debug image in production.

---

## Debugging notes

### TEE exception diagnostics

TEE attempt failures and labeled-output writer logs report exception types, status
codes, and code locations without arbitrary exception messages. Use WorkItem and
attempt resource names to correlate failures. Update diagnostic queries that
depend on exception text; `WorkItemAttempt.error_message` contains approved
diagnostic metadata and remains limited to 1,024 characters.

Deploy protected images for every enabled SubpoolAssigner, VidRankBuilder,
VidLabeler, and ResultsFulfiller consumer using the existing rollout and attestation
procedures. Old workers retain their previous diagnostic behavior until replaced.
Use a protected image for rollback. Previously stored errors and logs are not
rewritten by an image update.

* **Config caching** — the ResultsFulfiller and functions generally read their config at process
  start. After changing a config file in `EDPA_CONFIG_BUCKET`, recreate the affected MIG VMs or
  redeploy the function so the new config is picked up. **Update CMMS** performs this automatically.
* **Secret path mismatches** — the single most common failure. Every mounted secret
  path must match, character for character, the path in the config file that
  references it.
* **Region mismatch** — an `endpoint_uri` in a different region than the DataWatcher
  yields HTTP 404 on invocation.

For tracing a specific report and the full failure-mode catalog (model-line mismatch,
missing impression blobs, KMS-type mismatch, MIG scaling, capacity exhaustion), see
the [Report Debugging Guide](report-debugging-guide.md).

### VID labeling dispatch recovery

Newly registered uploads normally start through fast-path dispatch. Registration
is durable and acknowledged even when best-effort dispatch fails. The public
WorkItems API preserves backend `UNAVAILABLE` failures so the existing common-jvm
gRPC retry policy can handle a transient outage; backend diagnostics remain in the
server-side cause. If those retries are exhausted, scheduled dispatch can discover
the registered upload and start its eligible work.

Set `vid_labeling_dispatch_scheduler_config.schedule` for the deployment's recovery
needs. The following examples use `time_zone = "UTC"`:

| Deployment | Dispatch schedule | Purpose |
|---|---|---|
| CMMS development/cloud tests | `*/5 * * * *` | Allow another dispatch attempt during the bounded fixture setup wait |
| Long-lived deployment, four runs per day | `0 */6 * * *` | Check every six hours |
| Long-lived deployment, one run per day | `0 0 * * *` | Check daily |

Use 1–4 fallback runs per day (every 6–24 hours) for long-lived deployments. A
longer interval reduces metadata scans and increases the time a registration can
wait after fast-path retries are exhausted. Recovery also depends on service
availability and scan duration; a schedule does not set a completion deadline.

A `?mode=dispatch` tick scans metadata and starts eligible work; it does not rerun
completed labeling or the daily health checks. Deterministic WorkItem IDs and etag
claims protect dispatch when the fast path and monitor run concurrently.

The dispatcher and monitor each configure a maximum of one instance and one
concurrent HTTP request. The dispatcher and monitor can still run concurrently.
The monitor's dispatch and health modes share its instance. Long-running scans can
delay or skip a scheduled tick. Outbound RPC pacing remains process-scoped.

Dispatch Scheduler requests rely on the next scheduled invocation for recovery.
Daily health HTTP requests allow up to three retries, with 300–600 second backoff.
This uses the retry-count limit without an additional retry-duration window. Both
jobs allow 660 seconds for a request, beyond the monitor's 600-second timeout.
The monitor reports application dispatch/recovery issues through logs and metrics
and returns HTTP 200; Scheduler retries cover HTTP/platform failures only.

Health recovery creates at most three recovery WorkItems for a stuck transition.
If a previous recovery already exists, it must be older than the configured
`staleness_threshold` before another is created. A missing/future creation time or
failed lookup defers recovery. This prevents repeated health requests or a lost
HTTP response from consuming all three attempts while recovery is still in progress.

Memoized Phase-2 dispatch requires a registration-complete upload before listing its
immutable files. Keep the packing limits identical across retries: raw-byte limit,
1,000 files per job, 512 KiB serialized job metadata, and 3 MiB/50 jobs per create RPC.
Deploy matching metadata-service replay validation before updated producers.
A reused labeling-job request ID with changed file or model-line membership returns
ALREADY_EXISTS; retrying unchanged input preserves its existing job. Changing packing
limits for an in-progress upload requires explicit reconciliation rather than treating
changed batch-slot membership as replay.

Labeling-job Create and BatchCreate retries return the original committed creation
response: CREATED, update_time equal to create_time, the creation-time etag and no
error_message. Identity and immutable membership are retained. GetVidLabelingJob
exposes current lifecycle metadata and full stored diagnostics. Original creation
responses prevent later failure text from inflating creation replay batches.

### Respond to a function or scheduled job alert

Inspect the affected function or CronJob and its latest logs before replaying
work. A successful scheduled check can still report late or missing data. A
provider series that has never reported does not satisfy history based checks;
verify the enabled provider and job inventory independently before activation.
Leave `edpa_function_metric_policies_enabled` off until verification passes;
routing and legacy alert delivery are independent from this setting.
Confirm the fallback VID schedule and observe distinct dispatch, health and
healing series before changing the route. In the saved Terraform plan, check
that scheduled policies select the expected schedules and that the telemetry
switch and route produce the intended enabled state. For an inventory schedule with `paused = true`, confirm its identity is absent from the missed-run
query. During a coordinated rollout, Fetcher keeps the configured providers in Overview. On the
first resume apply, Terraform assigns the new timestamp during apply, so the query can be unknown
at plan time.

Keep the existing **Metadata cleanup WorkItem requires operator retry** log
alert and its configured route. The Data availability dashboard also shows
`edpa.data_availability.cleanup_work_item_failures` for diagnosis; it counts the
same failure and has no separate policy.

Deploy the availability and VID monitor producers before enabling the new
metric policies. Dashboards can be enabled independently. Confirm that a fresh
finding produces one result per delivery (EDP, model line, impression path and
storage root) for spurious deletions and one result per EDP for VID upload
hygiene. Confirm that a clean check clears each result and that a failed VID
crawl raises its own signal without reusing the previous findings. Compare
dated and undated deletions on Data availability and the five reason panels on
VID labelling. If a legacy metadata key matches no configured impression path,
the enabled monitor with the widest deletion lookback reports it once for that
bucket and model line; inspect the logs for the actual key. If an earlier alert catalog is already deployed, verify the new
queries and panels before applying a plan that removes the superseded policies.
Keep the existing availability alerts while comparing coverage.

Weekly recovery uses the EDP7 CronJob container and tracks the raw and VID
labelled impression paths separately in Dev, Head, and QA. Any error count
sample counts as completion. A nonzero count also raises the run error alert.
The separate correctness policy covers missing records and deleted records
with blobs, including cases the job repaired. Use the two correctness charts
and the failed blob and failed undelete charts to investigate.

The Fetcher per-provider freshness, HTTP failure, and consecutive report failure policies
stay disabled pending Dev verification in [#5339](https://github.com/world-federation-of-advertisers/cross-media-measurement/issues/5339).
Use the dashboard to check provider freshness and report failures when those panels are available.
Otherwise, check Fetcher execution logs for provider completions and report failures. For invocation
failures, check Cloud Run request logs; the Infrastructure dashboard also shows Cloud Run errors
when deployed.

For VID dispatch, use the p95 chart to inspect runtime by EDP and dispatch status. Its HTTP policy
covers repeated direct invocation failures. The existing queued
dispatch policies cover a failed WorkItem and exhausted delivery retries;
verify both and their routes before enabling queued dispatch. The scheduled
fallback has its own completion and dispatch error signals.

### Choose a response by impact

Use the impact category to choose a runbook. `WARNING` marks early warnings;
it does not change who is notified. Notification channels and delivery
verification are tracked in [#4912](https://github.com/world-federation-of-advertisers/cross-media-measurement/issues/4912).

| Impact category | Policies and signals | First response |
| --- | --- | --- |
| Customer-visible | Fulfilment failure rate and latency, empty metadata retries, Fulfilment queue age and dead letters, and oldest active WorkItem; Fetcher freshness, HTTP errors and report failures in dashboards, and storage failure and report refusal alerts; System API RPC errors | Identify the affected EDP or API method. Check report deadlines, queued work, and the failing dependency before retrying. |
| Data delayed | Event and queue function HTTP errors; Event Group Sync function and per-operation failures, and Activity Sync completion and failed items; availability sync RPC and unmapped keys, overdue or first uploads, overdue or incomplete dates, check execution and completion, cleanup queue and WorkItems, and recovery errors or missed runs; VID dispatch, health and healing completion; VID HTTP errors, stuck or failed uploads, fallback errors and recovery failures; VID worker errors and WorkItem latency; queue age and dead letters outside Fulfilment, other old active WorkItems and abandoned attempts; non-System API RPC errors and pod restarts; Dashboard Compliance missed or failed runs | Open the component dashboard for the provider or resource named in the incident. Check recent executions, subscription or WorkItem progress, and downstream deadlines. Repair the failure before replaying work. |
| Data correctness | Snapshot validation, spurious deletions and weekly recovery discrepancies; VID correction candidates, missing raw files or labelled outputs, unrouted or dropped impressions, rank overflow and backfill collisions, backfills outside retention, metadata state write failures, and healing operation failures | Identify the model line, input or metadata that is wrong. Compare with storage and the run logs before repairing or replaying work. |
| EDP hygiene | Invalid or unmapped Event Groups; VID upload hygiene issues | Find the affected EDP. Use the diagnostics to identify input or mapping changes and coordinate the fix with the provider. |
| Early warning or capacity | Cloud Run memory and instance limits, DataWatcher processing latency, Event Group account reconciliation, Fulfilment and VID instance group limits, VID memoized rank usage, API RPC p95 and memory, and high priority Spanner CPU | Look for sustained growth and check load, downstream latency or scaling limits before capacity is exhausted. |

The VID crawl failure alert is **Data delayed**: inspect the failing check
before interpreting the hygiene panels. Shared infrastructure is grouped by
the resource the operator can act on, such as a Pub/Sub subscription,
Scheduler job, Cloud Run service or Spanner instance. The System API RPC
error and latency queries require RPC samples. A total outage can leave both
queries empty; use a separate availability signal to check for an outage.

## Operator monitoring dashboards

After verifying the dashboard metric producers and scheduled job inventory, set
`edpa_operator_dashboards_enabled = true` in the CMMS environment configuration
and apply Terraform to deploy all six dashboards. The dashboards are off by default.

Open **Monitoring → Dashboards** in the CMMS project for the desired environment
and look for **Halo Ops - EDPA**. Each dashboard reads metrics from that project.

| Dashboard | Start here when you need to know |
|---|---|
| Overview | Are messages aging, retries exhausting, or Cloud Run functions failing? |
| Fulfilment | Are requisitions completing, and is the worker group near capacity? |
| VID labelling | Which processing phase is slow, failing, or accumulating work? |
| Data availability | Is each configured model line receiving and publishing current data? |
| Event Groups | Are Event Groups and activity being reconciled with the Kingdom? |
| Infrastructure | Are Cloud Run, Pub/Sub, API servers, or Spanner contributing to a failure? |

Break out health signals by EDP when the work can be attributed to a provider
and knowing who is affected changes the response. Keep fleet totals or a count
of affected model lines or providers beside the detailed charts. Use the EDP
breakdowns for data freshness, Event Group sync failures, and requisition
fulfilment failures. Alert by EDP where a single provider needs action; keep
additional detail such as the model line or Event Group operation when it helps
diagnose the incident. For shared infrastructure, use the resource the operator
can act on: Pub/Sub backlog by subscription, failed Cloud Scheduler attempts by
job, and Cloud Run instance saturation by service. The Infrastructure dashboard
shows the number of active instances for each service.

Use the dashboard filters for charts with the corresponding dimensions. The VID
labelling view has separate provider and model line labels for WorkItems and
impressions. The Data availability view uses provider keys for sync and cleanup.
For attributed monitor results, use the EDP, model line, and storage path. Leave
the Event Groups provider filter on all values when investigating a failure that
occurred before provider resolution. Error charts only have samples after an
error is reported; a missing sample also occurs when an optional workload is
disabled.

Oldest unacknowledged delivery is the initial stuck-work signal. End-to-end
fulfilment latency only measures completed work. Confidential Space and Cloud Run
do not expose a comparable application restart counter; the Infrastructure view
shows actual Kubernetes container restarts. Overview shows how long it has been
since each configured EDP completed a Fetcher pass and since the last Dashboard
Compliance response. Use the Fetcher provider filter for freshness, report
failures, latency, and volume.

Fulfilment and VID labelling show the same per-VM heap chart because the
deployed worker templates share a telemetry service name.

The scheduled availability and VID panels report measured execution success.
The Fulfilment provider panels show data once workers export the dedicated
per-provider metrics. The fleet charts use worker-wide metrics and remain
visible when an EDP is selected. In a Fulfilment incident, select the affected
EDP and compare the rolling one-hour failure rate to the 5% line. The
failed and total charts cover that same hour. The persistence chart is 1 when
there was at least one failure in each of the last three five-minute windows.
Either a rate above 5% or persistent failures can trigger the alert. A blank rate
means there were no observed outcomes to divide.

Observe a recent WorkItem snapshot before treating a zero count as healthy.
Scheduler failures and Event Group run ratios appear after those producers
export data.

Before deploying the completed monitoring panels or enabling metric alerts in an
environment, verify the metrics and identity labels in that project. For Event
Group Activities and Requisition Fetcher freshness, verify the registered
histograms and the configured CronJob and Fetcher EDP identities before the
first sample. For the other panels, verify emitted metrics.
WorkItem polling also requires a representative query cost check and a canary
that verifies snapshot freshness.

Set `edpa_scheduled_job_inventory` in the environment's CMMS inputs for each
supported, enabled schedule or mode. Use the labels emitted by that job, set
`enabled_since_seconds` to the time it was enabled, and set `max_age_seconds`
to the schedule interval plus startup and processing grace. For example, a
six-hour fallback can use seven hours (25200 seconds) if one hour covers the
normal runtime and metric delay. Omit schedules that are retired or undeployed.
For an availability monitor reading the bucket root, use an empty string for
the impression path label. Recovery entries use the CronJob container name
and the relative impression path; separate jobs may use the same path.

CMMS derives the Requisition Fetcher EDP list from the deployed
`requisition-fetcher-config.textproto`. Set `edpa_fetcher_freshness_wait_minutes`
to change the shared alert and Overview window (70 minutes in Dev). During a
coordinated rollout, Overview continues showing freshness. When Terraform
resumes Scheduler, Overview and the alert start a full new window.

Each new observation in the registered Fetcher latency histogram marks a
completed provider pass, even when it finds no requisitions. A provider with no
completions becomes overdue after its grace period. Overview plots age in
minutes. The adjacent chart shows report failures per EDP because a pass can
complete with individual report failures. The service-wide HTTP alert remains
separate.

For Event Group Activities, add one inventory entry per enabled data provider.
Use the Kubernetes CronJob name as the entry ID (for example,
`sync-event-group-activities-edp7-cronjob`), set `job = "event_group_activities"`,
and set `max_age_seconds = 90000` (25 hours). Set `labels.container_name` to the
CronJob's container name (for example, `sync-event-group-activities-edp7-container`)
and `labels.data_provider_name` to the full Kingdom resource name
(`dataProviders/<id>`).

For a planned pause of an inventory schedule such as the Event Group Activities
CronJob, keep its entry and apply `paused = true` before suspending the job. Its
missed-run alert and Overview signal stop tracking it; other schedules and
execution-error policies remain active. To resume, unsuspend the job first,
then apply `paused = false`. This starts a full new completion window (25 hours
for Event Group Activities). Keep `paused = false` on later applies so Terraform
retains the resume time. Leave `paused` unset for entries using their original
deployment timestamp. The inventory setting controls monitoring only; it does
not change Kubernetes or Cloud Scheduler.

Terraform registers the sync-duration histogram in Cloud Monitoring before the
first run, so a job that has never completed can still alert. The histogram
records a completion when the sync reaches the end, even if an individual Event
Group fails. Those failures use a separate alert.
If the CronJob has no completion in 25 hours, the missed-run alert identifies it
by the same inventory ID shown in Overview. Find the latest Kubernetes Job
owned by that CronJob. Check its status and events with
`kubectl -n NAMESPACE describe job JOB_NAME` and its logs with
`kubectl -n NAMESPACE logs job/JOB_NAME`. If there is no Job, check the
CronJob's status and events.

**Missed scheduled runs** reports configured jobs without a recent completion
after their grace expires, including jobs that never emitted. It covers the
entire configured inventory regardless of the provider filters. An empty chart
also occurs before an inventory is configured.
