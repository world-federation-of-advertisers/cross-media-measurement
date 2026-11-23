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

See [Measurement value diagnostics](/docs/edpaggregator/report-debugging-guide.md#measurement-value-diagnostics)
for the values controlled by each flag. Full gRPC request/response debug logging
has its own setting; markets that disable value logging should review that
setting as well.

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

Deploy the release that introduces queued routes with one **Update CMMS** run, during a window
with no raw `done` notifications in flight and no active healing operation. Terraform creates the
dispatch queue and its IAM grants before it uploads the DataWatcher configuration. Follow
[the VID dispatch migration guide](../operations/migrating-vid-labeling-dispatch.md) for the
deployment order, generation-checked CLI retries and rollback.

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

All ten functions are configured through a single `cloud_function_configs` map.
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

Use one normal **Update CMMS** deployment for this stack. It applies the EDPA
schema through the internal server's schema-updater init container, rolls metadata
services, and uses Terraform to roll compatible workers and flags. Do not sequence
individual services or edit Terraform-owned MIGs, schedulers, or flags by hand.

#### Checked online rollout and the maintenance alternative

Use the normal **Update CMMS** workflow with **vid-labeling-cutover-mode=online**
for a compatible upgrade. This mode requests neither an EDP pause nor a manual
queue drain. It requires a preceding successful receipt with the same storage/API
and configuration contract, and checks actual serving consumer versions before
normal deployment. Changed shared platform/control-plane code cannot bypass its
ordinary quiescence. Missing evidence does not certify a legacy upgrade.

Terraform exports **vid_labeling_rollout_manifest** with expected function hashes,
protocol/config identity, queues and MIGs. Its identity includes dispatcher packing
settings and storage routing. A Terraform-managed read-only reader gate checks
each relevant function's actual ready Cloud Run revision and traffic before new
VID MIG templates roll. Final checks cover schema-init success, metadata images,
every MIG instance and all serving function revisions; desired templates alone
are insufficient.

The final-stack **VidLabelingPublicationSmoke** runs two production sink instances
concurrently against a fresh GCS prefix under **rollout/**. It verifies two complete
attempt files, one winning sidecar and the selected decryptable data/key pair,
then deletes only that run's objects. Synthetic events and an ephemeral local
test KEK exercise publication without production KMS permissions or EDP data.
Normal zero-membership pipeline regressions remain required alongside this smoke.

Specify **vid-labeling-receipt-uri**, for example
**gs://DEPLOYMENT_CONFIG_BUCKET/rollout/ENVIRONMENT/vid-cutover.json**.
Updates use exact GCS generation conditions and a unique cutover ID. Only a
completed READY receipt authorizes another online rollout; partial/failed
verification is not compatibility proof.

The initial breaking upgrade has concrete legacy incompatibilities:

- Older Phase-0 consumers find canonical shard keys. New output uses a DEK-scoped
  **.../subpoolOffset/N/attempt/HASH** key. Current readers have a legacy fallback;
  old consumers cannot discover new attempts. Old merged writers can also replace
  canonical output without the new generation/state guards.
- Older Phase-2 consumers decrypt canonical data. New writers publish
  **.attempt-UUID** data selected by an immutable canonical sidecar. Old writers
  can overwrite canonical data/sidecar state; old readers do not follow the new URI.
- Older SubpoolAssigner interprets any present **last_shard_result** as ranking.
  A present empty result now means direct labeling. Existing RPCs have no caller
  version negotiation for both meanings.
- Changed packing limits can change immutable job membership for a request-ID
  slot. Existing uploads have no persisted packing-version choice.
- Legacy marks can lack original-input fingerprints. Current aggregate state
  cannot establish exact immutable-input replay.

Versioned queues/storage namespaces and a persisted per-upload processing/packing
contract are the possible bridge for active legacy work, along with legacy-response
compatibility and consumer-first routing. A deployment label alone is not that
bridge. This release does not weaken replay checks or invent lost input evidence
to claim legacy mixing is safe. Its online route requires an unchanged previously
attested contract; use maintenance for an unversioned first upgrade or changed
contract.
