# EDP Aggregator Metadata Operator Guide

Operational reference for the two metadata-heavy components of the EDP Aggregator
pipeline: the **RequisitionFetcher** Cloud Function and the **ImpressionMetadata
service** (public v1alpha API, internal API, and its Spanner backing table). It
covers how they behave at scale, the tuning knobs that matter, the failure modes
to watch for, and a symptom → diagnosis → fix playbook.

This guide assumes familiarity with the deployment mechanics in the
[deployment guide](deployment-guide.md) and the end-to-end request flow in the
[report debugging guide](report-debugging-guide.md). Where those already cover a
topic (config file layout, secret mappings, log locations), this guide links
rather than repeats.

## Contents

- [Component overview](#component-overview)
- [RequisitionFetcher: how it works](#requisitionfetcher-how-it-works)
- [RequisitionFetcher: tuning knobs](#requisitionfetcher-tuning-knobs)
- [RequisitionFetcher: behavior at scale](#requisitionfetcher-behavior-at-scale)
- [ImpressionMetadata service: how it works](#impressionmetadata-service-how-it-works)
- [ImpressionMetadata service: behavior at scale](#impressionmetadata-service-behavior-at-scale)
- [Spanner mutation limits (both paths)](#spanner-mutation-limits-both-paths)
- [Metrics to watch](#metrics-to-watch)
- [Troubleshooting playbook](#troubleshooting-playbook)
- [Quick tuning reference](#quick-tuning-reference)

## Component overview

| Component | Runtime | Backing store | What it does |
|-----------|---------|---------------|--------------|
| RequisitionFetcher | HTTP Cloud Function (gen2), triggered by Cloud Scheduler | Writes GroupedRequisitions blobs to GCS; calls the RequisitionMetadata and Secure Computation APIs | Streams `UNFULFILLED` requisitions from the Kingdom, groups them by report, persists and queues their metadata, then submits one deterministic ResultsFulfiller WorkItem per group |
| RequisitionMetadata service | gRPC service (public v1alpha + internal), in the EDPA cluster | Spanner `RequisitionMetadata` + `RequisitionMetadataActions` | Idempotent create/list/refuse/queue of per-requisition metadata; the source of truth for what the fetcher has already persisted and what the results-fulfiller should process |
| ImpressionMetadata service | gRPC service (public v1alpha + internal), in the EDPA cluster | Spanner `ImpressionMetadata` | Records where each EDP's encrypted impression blobs live and the model line / event group / interval they cover; queried by the results-fulfiller and by data-availability |
| data-availability-sync | HTTP Cloud Function, triggered by a `done` blob | Calls the ImpressionMetadata service | Reads `metadata*.binpb` on `done`, upserts ImpressionMetadata, and updates Kingdom data-availability intervals |

The RequisitionFetcher is the write-heavy producer on the requisition side; the
ImpressionMetadata service is the read-heavy lookup on the impression side that
the results-fulfiller depends on. Both are metadata-bound, so both are governed
by the same two forces: **Spanner per-transaction mutation limits** and
**throttled, mostly-serial RPC pacing**.

## RequisitionFetcher: how it works

Each scheduled invocation:

1. Streams `UNFULFILLED` requisitions from the Kingdom through a bounded channel
   into a **single consumer coroutine**. Requisitions are buffered in memory
   keyed strictly by `reportId` (not by `updateTime` — a multi-metric report
   legitimately spans many `updateTime`s, and keying on it would fragment every
   such report into one blob per requisition).
2. Dispatches buffers by two triggers, neither of which is end-of-stream (the
   stream carries no per-report completeness signal and can outlive the instance):
   - **Periodic drain** — every `FLUSH_INTERVAL` (default 5m) a background ticker
     flushes *all* open buffers. This is the primary trigger.
   - **Total-bytes backstop** — when serialized bytes across all open buffers
     reach `MAX_TOTAL_BUFFERED_BYTES` (default 256 MiB), all buffers flush
     immediately, bounding memory between ticks.
3. For each drained report, lists existing RequisitionMetadata for that report,
   filters to the not-yet-recorded requisitions, validates them, and splits them
   into groups of at most `MAX_REQUISITIONS_PER_GROUP` (default 1000).
4. For each valid direct-dispatch group, writes the blob under the dedicated direct
   namespace, atomically registers all metadata rows in `QUEUED` with the
   deterministic WorkItem name `workItems/results-fulfiller-<group-id>`, and only
   then ensures that WorkItem through the Secure Computation API. The WorkItem
   carries the persisted blob URI and the configured `ResultsFulfillerParams`.

This ordering makes every handoff recoverable. A crash before metadata registration
can leave only an unreferenced direct-prefix blob. A crash after registration leaves
`QUEUED` rows that the next invocation rediscovers using their stored `blob_uri`.
`EnsureWorkItem` atomically creates the WorkItem and pending publication, returns a
matching queued or running WorkItem without republishing it. A WorkItem created by
`EnsureWorkItem` cannot run before all metadata rows for its blob are durable and
queued, and its initial publication cannot be stranded between the WorkItem commit
and outbox commit. Use `RetryWorkItem` for explicit repair of a queued WorkItem
that has no outbox record.

If a worker completes while the fetcher reconciles an existing WorkItem, the
fetcher accepts `SUCCEEDED` only after verifying the queue, application parameters,
and persisted blob URI. It does not republish completed work or automatically retry
a `FAILED` WorkItem. A mismatched WorkItem remains an error requiring investigation.
Completion reconciliation requires the control plane's `INVALID_WORK_ITEM_STATE`
error details; other precondition and lookup failures remain errors. Reconciliation
of active work preserves the original packed parameters, including trace context.

Keep the configured direct-dispatch prefix unchanged while any direct group remains
`STORED`, `QUEUED`, or `PROCESSING`. Recovery compares each persisted `blob_uri`
with a URI derived from the current prefix, so changing it earlier prevents the
fetcher from recognizing and recovering those groups.

A report whose requisitions all arrive in one window becomes a single blob; a
report straddling K drain windows (or a byte-cap flush) is split across ~K blobs.
Splits are counted in the `buffer_splits` metric.

## RequisitionFetcher: tuning knobs

Runtime knobs are environment variables on the Cloud Function, set through
`requisition_fetcher_env_var`. Function memory, timeout, and instance limits are
inputs to the HTTP Cloud Function module. The EDP Aggregator module sets fetcher
memory to `4GiB`; the generic HTTP module defaults to `512MB`.

| Knob | Where | Default | Effect |
|------|-------|---------|--------|
| `FLUSH_INTERVAL` | env var | `5m` | Wall-clock period between forced drains. Must be **less than the function timeout** or the ticker never fires. |
| `MAX_TOTAL_BUFFERED_BYTES` | env var | `268435456` (256 MiB) | Memory backstop across all open buffers (serialized bytes). **Set as a plain integer number of bytes** — it is parsed with `toLongOrNull()`, so a human-readable value like `256MiB` is silently ignored and falls back to the default. Lower it to drain sooner and cap heap; raise it to hold more and split less. |
| `MAX_REQUISITIONS_PER_GROUP` | env var | `1000` | Max requisitions per blob / per metadata `BatchCreate`. Bounds the Spanner mutation count per transaction. |
| `METADATA_REQUEST_INTERVAL` | env var | `100ms` | Minimum interval between RequisitionMetadata service RPCs. The pacing multiplier for all list/batch-create calls. |
| `CONTROL_PLANE_REQUEST_INTERVAL` | env var | `100ms` | Minimum interval between Secure Computation WorkItems API RPCs. Each direct group requires one idempotent `EnsureWorkItem` call. |
| `SECURE_COMPUTATION_CONTROL_PLANE_TARGET` | env var | none | Secure Computation Control Plane gRPC target. Required because every EDP must configure `work_item_dispatch`. |
| `SECURE_COMPUTATION_CONTROL_PLANE_CERT_HOST` | env var | none | Optional server name used to verify the Control Plane TLS certificate when it differs from the target host. |
| `GRPC_REQUEST_INTERVAL` | env var | `1s` | Minimum interval between Kingdom mutation RPCs (e.g. `refuseRequisition`). |
| `KINGDOM_EVENT_GROUP_REQUEST_INTERVAL` | env var | `50ms` | Minimum interval between Kingdom `getEventGroup` RPCs (called during grouping). |
| `KINGDOM_LIST_REQUEST_INTERVAL` | env var | `250ms` | Process-scoped minimum interval between application-level Kingdom `ListRequisitions` calls, shared across providers. |
| `PAGE_SIZE` | env var | `50` | Starting page size for `listRequisitions`. Halved and retried only for identified oversized gRPC responses (surfaced by the `page_size_reductions` metric), down to a floor of 1. |
| function timeout | terraform `timeout_seconds` | `1740s` | HTTP response timeout. Keep it above `FLUSH_INTERVAL` and below the Scheduler attempt deadline (`1800s` in Halo-managed environments). A timeout does not terminate application work. |
| max instances | terraform `max_instances` | `1` | With instance concurrency 1, limits admitted HTTP requests. It is not a durable lock against work continuing after a response timeout. |
| function memory | terraform `memory` on the HTTP Cloud Function module | `4GiB` for the requisition-fetcher | Container allocation, shared by heap, direct buffers, thread stacks, and other JVM overhead. The generic module default remains `512MB`. |
| JVM heap | `JAVA_TOOL_OPTIONS` in CMMS | `-Xmx2G` (2 GiB) | Heap ceiling. Tune `MAX_TOTAL_BUFFERED_BYTES` below the available heap after allowing for unpacked protobuf objects and other live data. |
| JVM direct memory | `JAVA_TOOL_OPTIONS` in CMMS | `-XX:MaxDirectMemorySize=256M` (256 MiB) | Separate ceiling for direct buffers, including gRPC transport buffers. It consumes container memory outside the heap. |

### The timeout / drain / schedule relationship

Keep the flush interval below the HTTP timeout so periodic drains can run.
Halo-managed environments use a 1,740-second HTTP timeout and a 1,800-second
Scheduler attempt deadline. Scheduler caps HTTP attempts at 30 minutes; do not
raise the function timeout toward the gen2 60-minute maximum on this path.

Cloud Scheduler serializes executions of one job, delaying its next scheduled
start while an attempt is running. A five-minute schedule keeps small workloads
responsive without requiring a wider interval for long attempts. Direct test
triggers and retries are separate invocation paths. A response timeout does not
stop application work, and instance concurrency alone does not prove a scan
has finished. Requisition grouping and dispatch must remain idempotent.

### Production sizing

The requisition-fetcher uses a 4 GiB container with a 2 GiB heap and 256 MiB
direct-memory ceiling. The remaining container memory accommodates thread stacks,
metaspace, and other native allocations. The buffered-byte metric covers open
buffers; queued work, the active group, and decrypted protobufs also use heap.
A data provider with a large
`UNFULFILLED` backlog may need further tuning:

- **Timeout**: keep the HTTP timeout below the Scheduler attempt deadline,
  which is capped at 1,800 seconds. For backlogs that exceed this window, reduce
  per-scan work and inspect RPC pacing and database latency instead of increasing
  the timeout past the Scheduler limit.
- **Memory vs. buffer cap**: `MAX_TOTAL_BUFFERED_BYTES` bounds serialized
  buffered data; unpacked protobuf objects use additional heap. Increasing only
  the container's `memory` allocation does not raise the heap or direct-memory
  ceilings. To enlarge buffers, tune the heap ceiling, container allocation, and
  buffer cap together, retaining space outside the heap for direct buffers and
  JVM overhead. Do **not** set `MAX_TOTAL_BUFFERED_BYTES` below a single report's
  working set, or the backstop fires mid-report and refragments. Keep it above
  that working set and below what the heap can hold after unpacked-proto overhead.
  CMMS preserves unrelated operator-supplied `JAVA_TOOL_OPTIONS` flags and appends
  its heap and direct-memory ceilings; changing those ceilings requires changing
  the CMMS configuration, rather than setting an earlier conflicting JVM flag.

## RequisitionFetcher: behavior at scale

Worked example: **5,000 `UNFULFILLED` requisitions in one run.** The cost profile
depends heavily on how they distribute across reports, because all metadata work
is per-report.

| Distribution | Reports | Metadata list RPCs | List cost @ 100ms serial |
|--------------|---------|--------------------|--------------------------|
| 5,000 reports × 1 req | 5,000 | ~5,000 | ~500s — problematic |
| ~50 reports × 100 req | ~50 | ~50 | ~5s — fine |
| 10 reports × 500 req | 10 | ~50 (paged) | ~5s — fine |

In practice a report carries many requisitions (tens to hundreds), so the
realistic shape is the middle row: **metadata listing is a non-issue** (~50
throttled RPCs). The costs that actually scale with the 5,000 total are:

1. **RequisitionSpec decryption.** Each requisition's spec is currently decrypted
   twice (once to validate, once to group), all serial on the one consumer. At
   5,000 requisitions that is 10,000 HPKE decryptions where 5,000 would do — the
   dominant CPU cost at scale. Tracked as a follow-up optimization.
2. **Blob and metadata-batch size.** A large report groups into a large blob
   (hundreds of unpacked `Requisition` protos held in memory) and one metadata
   `BatchCreate` of hundreds of rows. Memory is bounded by
   `MAX_TOTAL_BUFFERED_BYTES`, the JVM heap ceiling, and the function allocation;
   the batch size is bounded by
   `MAX_REQUISITIONS_PER_GROUP` (see mutation limits below).
3. **Registration and WorkItem RPCs.** Direct dispatch adds one atomic metadata
   registration RPC and one Secure Computation `EnsureWorkItem` RPC per group.
   Metadata calls are paced by `METADATA_REQUEST_INTERVAL`; control-plane calls
   are paced by `CONTROL_PLANE_REQUEST_INTERVAL`.

### Failure modes at scale, and why they are recoverable

| Failure | Trigger | Consequence | Recovery |
|---------|---------|-------------|----------|
| **OOM** | Unpacked buffers exhaust the JVM heap, or process memory exceeds the container allocation | Invocation fails or instance is killed mid-run | Requisitions are retried next run. Lower `MAX_TOTAL_BUFFERED_BYTES` for heap pressure; a larger heap requires raising the CMMS `-Xmx` ceiling and function `memory` together. Check direct and native allocations for container OOM kills. |
| **Timeout** | Run exceeds `timeout_seconds` (large backlog, serial decrypt) | HTTP response ends; application work may continue | Completed groups are consistent; incomplete work is retried idempotently. Keep the HTTP timeout below the Scheduler attempt deadline and investigate slow scans. |
| **Oversized metadata batch** | A single group exceeds the Spanner mutation limit | `BatchCreate` fails every run → wedge | Prevented by `MAX_REQUISITIONS_PER_GROUP` chunking; do not raise it past the safe bound. |
| **Queue RPC failure** | Metadata service is unavailable or a row update conflicts | No WorkItem is created for the partially queued group | The next invocation lists the group, queues the remaining `STORED` rows, and then dispatches it. |
| **WorkItem RPC failure** | Secure Computation API is unavailable, or the create response is lost | Every row remains `QUEUED`; the WorkItem may or may not exist | The next invocation gets the deterministic WorkItem name before retrying create. An existing item and an `ALREADY_EXISTS` race are success. |

Every fetcher failure mode is recoverable because `UNFULFILLED` requisitions
remain fetchable, metadata creation uses deterministic `request_id` values, and
WorkItem creation uses a deterministic ID. The practical risk is **no forward
progress until tuned**, not data loss.

## ImpressionMetadata service: how it works

The ImpressionMetadata service records, per EDP, where encrypted impression blobs
live and what they cover. It exposes matching **public v1alpha** and **internal**
gRPC surfaces:

- `CreateImpressionMetadata` / `BatchCreateImpressionMetadata`
- `UpdateImpressionMetadata` / `BatchUpdateImpressionMetadata`
- `GetImpressionMetadata` / `ListImpressionMetadata`
- `DeleteImpressionMetadata` / `BatchDeleteImpressionMetadata` (soft delete)
- `UndeleteImpressionMetadata` (restore a soft-deleted resource)
- `ComputeModelLineBounds`

Writes come from **data-availability-sync** (on `done` blobs) and **cleanup**
(on blob deletion). Reads come from the **results-fulfiller** (to locate the
impression blob for a model line + event group + interval) and from
data-availability.

### The Spanner `ImpressionMetadata` table

Columns (14, verified against the live schema after all migrations):
`DataProviderResourceId`, `ImpressionMetadataId`, `ImpressionMetadataResourceId`,
`CreateRequestId`, `UpdateRequestId`, `BlobUri`, `BlobTypeUrl`,
`EventGroupReferenceId`, `CmmsModelLine`, `IntervalStartTime`, `IntervalEndTime`,
`State`, `CreateTime`, `UpdateTime`.

Indexes:

There are 6 secondary indexes (verified against the live schema):

| Index | Null-filtered? | Purpose |
|-------|----------------|---------|
| `ImpressionMetadataByResourceId` (unique) | no | Lookup by resource ID. Entry on every create. |
| `ImpressionMetadataByCreateRequestId` (unique) | yes | Idempotency on create. Populated on create. |
| `ImpressionMetadataByBlobUri` (unique) | no | Lookup / cleanup by exact blob URI. Entry on every create. |
| `ImpressionMetadataByBlobUriPrefix` (non-unique) | no | Prefix lookup by blob URI. `BlobUri` is `NOT NULL`, so an entry on every create. |
| `ImpressionMetadataByUpdateRequestId` (unique) | yes | Idempotency on update. `UpdateRequestId` is NULL on create, so no cost on the create path (only on update). |
| `ImpressionMetadataByListFilterAndPagination` | no | Backs `ListImpressionMetadata` (model line + event group + state + interval) and pagination. Entry on every create. |

Entity keys live in an interleaved child table, `ImpressionMetadataEntityKeys`
(`DataProviderResourceId`, `ImpressionMetadataId`, `EntityType`, `EntityId`),
`INTERLEAVE IN PARENT ImpressionMetadata ON DELETE CASCADE`, with a
`ImpressionMetadataEntityKeysByTypeAndId` index. Each entity key on a row is one
additional interleaved row plus its index entry — factor this into write
mutation cost for entity-keyed metadata, and note it backs the `entity_keys`
list filter.

`ListImpressionMetadata` is backed by `ImpressionMetadataByListFilterAndPagination`
(`DataProviderResourceId`, `CmmsModelLine`, `EventGroupReferenceId`, `State`,
`IntervalStartTime`, `IntervalEndTime`, `CreateTime`,
`ImpressionMetadataResourceId`). The public filter exposes `model_line`,
`event_group_reference_id`, `interval_overlaps`, `blob_uri_prefix`,
`entity_keys`, `blob_uris`, and `state` (plus a `show_deleted` flag that controls
whether soft-`DELETED` rows are eligible to be returned). A filter that supplies
the leading index columns (model line, then event group, then state, then
interval) is a range scan; one that omits them cannot use
the index efficiently.

## ImpressionMetadata service: behavior at scale

- **`BatchCreate` from data-availability-sync** is the write hot path. Like the
  requisition side, each batch is one Spanner read-write transaction, so the
  batch size must stay under the mutation limit (see below). A day's worth of
  metadata for many event groups × dates is created here.
- **`ListImpressionMetadata` from the results-fulfiller** is the read hot path.
  It is paginated and index-backed; keep filters aligned to the index prefix
  (model line, then event group, then interval) so they stay range scans.
  The fulfiller requests `IMPRESSION_METADATA_VIEW_BASIC` with 1,000 records per
  page. This view omits `entity_keys` from the internal database projection while
  preserving entity-key filtering and all other response fields. Other list
  callers receive `IMPRESSION_METADATA_VIEW_FULL` unless they select a view.
  For staged upgrades, deploy the internal metadata API and system API servers
  before the results-fulfiller so both servers honor the compact view.
- **`ComputeModelLineBounds`** aggregates over a model line's rows to find the
  covered interval. It scans more rows than a point lookup; call it deliberately
  (e.g. once per planning step), not in a tight loop, and expect its cost to grow
  with the number of rows for the model line.
- **Soft deletes** (`DeleteImpressionMetadata` sets `State`, does not remove the
  row). Rows accumulate; a table that only ever soft-deletes grows monotonically.
  Factor this into list-scan cost over time.

## Spanner mutation limits (both paths)

Spanner caps a single read-write transaction at ~80,000 mutations, counting a
mutation per written cell **and** per secondary-index entry. Both batch-create
paths are bounded to stay well under this:

- **RequisitionMetadata**: each requisition writes a base row (~15 written
  columns — a 16th, `RequisitionMetadataIndexShardId`, is `GENERATED ALWAYS`;
  8 secondary indexes) plus a `RequisitionMetadataActions` row recording the
  `UNSPECIFIED → STORED` transition (~6 columns, 3 indexes) in the same
  transaction — roughly 30 mutations/requisition counting one entry per index,
  up to ~64 counting every index cell. At the `MAX_REQUISITIONS_PER_GROUP`
  default of 1000 that is ~30k–64k mutations, under the limit even in the worst
  case. **Do not raise `MAX_REQUISITIONS_PER_GROUP` without redoing this
  arithmetic** — an oversized group produces a batch that fails every run and
  wedges the report.
- **ImpressionMetadata**: on the impression-blob create path a row writes its
  populated base cells plus index entries for the 5 indexes that are populated on
  create — `ByResourceId`, `ByCreateRequestId`, `ByBlobUri`, `ByBlobUriPrefix`,
  and `ByListFilterAndPagination` (the other 3 indexes are NULL-keyed on this
  path: `ByUpdateRequestId` until an update, and the two upload-linkage indexes
  unless the FK columns are set). That is roughly ~20 mutations/row, plus **one
  interleaved `ImpressionMetadataEntityKeys` row + its index entry per entity
  key**. `BatchCreate` size is bounded by the caller (data-availability-sync);
  size the batch so `rows x (~20 + 2 x entity_keys)` stays well under the ~80k
  limit. If you see `BatchCreate` failures citing transaction size, reduce the
  batch size at the caller.

## Metrics to watch

RequisitionFetcher (prefix `edpa.requisition_fetcher.`):

| Metric | Meaning | Watch for |
|--------|---------|-----------|
| `requisitions_fetched` | Requisitions streamed from the Kingdom per run | Sudden drop to 0 with a known backlog → fetcher not seeing work |
| `buffer_splits` | Reports written across more than one blob | A sustained rise → drains firing mid-report (interval too short or buffer cap too low) |
| `open_buffer_high_water_mark` | Peak count of concurrently open report buffers | Growth toward memory pressure |
| `buffered_bytes_high_water_mark` | Peak serialized bytes buffered | Approaching `MAX_TOTAL_BUFFERED_BYTES` routinely → raise memory or lower the cap deliberately |
| `report_failures` (with `error_type`) | Per-report processing failures | A non-transient `error_type` recurring on the same `(data_provider, report_id)` across runs → code bug, will not self-heal |
| `report_refusals` | Reports refused (invalid spec, mixed model lines) | Spikes indicate upstream config problems |
| `recovery_rebuilds` / `recovery_skipped_incomplete` | Blob-recovery outcomes for STORED-but-missing blobs | `recovery_skipped_incomplete` climbing on the same group → a blob is lost and not re-buildable from the current stream |
| `page_size_reductions` | Adaptive `listRequisitions` page-size halvings | Frequent reductions → Kingdom responses near the gRPC message limit |
| `storage_writes` / `storage_fails` | Grouped-requisition blobs written to / failed to write to GCS | Any sustained `storage_fails` → GCS write problem (permissions, quota, outage) blocking dispatch |
| `fetch_latency` | Latency from fetch start to storage completion per run | Rising toward the HTTP timeout → investigate scan work and RPC latency; keep the timeout below the Scheduler attempt deadline |

There is not currently a dedicated WorkItem-dispatch metric. For the handoff,
inspect `RequisitionMetadata.State` / `WorkItem` and the RequisitionFetcher logs;
the exact queries and log messages are in the
[report debugging guide](report-debugging-guide.md#s4-a--edp-aggregator-path).

Check metrics and traces before grepping logs — see the
[report debugging guide](report-debugging-guide.md#telemetry-metrics-and-traces-check-before-grepping-logs).

## Troubleshooting playbook

### Fetcher runs but writes nothing / one blob per requisition

- `requisitions=1` in every `Wrote grouped requisitions blob` log line **for the
  same report in the same run** is fragmentation; across different runs it is
  just the report accumulating over time (normal). Confirm by grouping
  `RequisitionMetadata` by `GroupId` and `Report`: a group with >1 requisition at
  a single `CreateTime` proves grouping is working.
- If genuinely fragmented, check `FLUSH_INTERVAL` is not far shorter than the
  time a report's requisitions take to arrive, and that `MAX_TOTAL_BUFFERED_BYTES`
  is not set below one report's working set.

### Fetcher times out (504) or is killed mid-run

- Large `UNFULFILLED` backlog or slow RPCs can exceed the HTTP timeout.
  Keep `FLUSH_INTERVAL` below that timeout and the timeout below Scheduler’s
  attempt deadline (maximum 1,800 seconds). Investigate scan size, database
  latency, and RPC pacing; a 504 does not prove the handler has stopped.
- Confirm it is not a stale-token artifact of a long wait — see the
  [capacity-vs-auth failure mode](report-debugging-guide.md#capacity-exhaustion-masquerading-as-auth-failures).

### Fetcher OOMs

- Distinguish a JVM heap allocation failure from a container OOM kill. Lower
  `MAX_TOTAL_BUFFERED_BYTES` to reduce buffered heap; check
  `buffered_bytes_high_water_mark` and leave room for unpacked protobuf objects.
  A larger heap requires changing the CMMS `-Xmx` ceiling and function `memory`
  together. Increasing the container allocation alone leaves the configured heap
  ceiling unchanged.
  For container OOM kills, also inspect direct buffers and other native memory.

### `BatchCreate` fails citing transaction/mutation size

- A group or batch exceeded the Spanner mutation limit. On the requisition side,
  ensure `MAX_REQUISITIONS_PER_GROUP` is at its safe default (1000) and was not
  raised. On the impression side, reduce the batch size at data-availability-sync.

### Requisitions remain `STORED` or `QUEUED`

- A `STORED` row has not completed the direct-dispatch metadata transition.
  Check the RequisitionFetcher logs for a queue RPC error and verify the
  RequisitionMetadata service is reachable. The next scheduled invocation
  retries the group.
- A `QUEUED` row has a deterministic WorkItem name. Check that value first. If
  any unfinished row in the group is `QUEUED`, search the RequisitionFetcher
  logs for the corresponding `Created WorkItem` or existing-WorkItem message,
  then inspect that WorkItem in the Secure Computation system. Mixed terminal
  and `STORED`/`QUEUED` rows are retried using only the unfinished rows. Do not
  create a replacement with a different ID; the next invocation safely retries
  the deterministic ID. A terminal WorkItem with unfinished metadata is an
  invariant violation and requires operator investigation rather than automatic
  redispatch. After remediating a `FAILED` WorkItem, call `RetryWorkItem` explicitly.
  For an abandoned `RUNNING` WorkItem, first confirm its worker has stopped, call
  `FailWorkItemAttempt` for the exact active attempt, and then call `RetryWorkItem`.
  `RetryWorkItem` rejects a `RUNNING` WorkItem while an active attempt remains.

## Quick tuning reference

| Symptom | First knob to reach for |
|---------|-------------------------|
| Periodic drain never happens | Raise `timeout_seconds` above `FLUSH_INTERVAL` |
| OOM | Lower `MAX_TOTAL_BUFFERED_BYTES`; a larger heap requires raising CMMS `-Xmx` and function `memory` together |
| Timeout on large backlog | Inspect scan work and RPC latency; keep HTTP timeout below Scheduler’s 1,800s maximum |
| Too many `buffer_splits` | Raise `MAX_TOTAL_BUFFERED_BYTES` within heap headroom, or lengthen `FLUSH_INTERVAL` |
| Metadata RPCs too slow | Lower `METADATA_REQUEST_INTERVAL` (if the service can take the load) |
| WorkItem API RPCs too slow | Lower `CONTROL_PLANE_REQUEST_INTERVAL` (if the Control Plane can take the load) |
| Requisitions remain `STORED` / `QUEUED` | Check RequisitionFetcher queue/dispatch logs and the deterministic `WorkItem` value |
| Overlapping runs | Check direct triggers, timeouts, and idempotency; instance concurrency is not a durable lock |
| `BatchCreate` mutation-limit failure | Keep `MAX_REQUISITIONS_PER_GROUP` at its safe default |

### Kingdom listing rate limits

`KINGDOM_LIST_REQUEST_INTERVAL` controls a process-scoped throttle shared across
RequisitionFetcher providers (default `250ms`). It paces each application-level
ListRequisitions call, including transient-error retries and retries with smaller
pages. Account for the
number of instances and other callers when sizing it against a shared Kingdom
quota. Transport retries follow the existing common-jvm gRPC channel policy and
are not paced separately by this throttle.

The fetcher, simulator, and population provider retry `DEADLINE_EXCEEDED` and `UNAVAILABLE` listing
failures up to three application-level attempts, using jittered exponential
backoff and the same request. Each attempt retains its gRPC deadline. Permanent
errors and response-size failures are not retried by this policy; oversized
fetcher pages still use the existing page-size halving.

Kingdom's [RateLimitConfig](../../src/main/proto/wfa/measurement/config/rate_limit_config.proto)
can exempt an authenticated client from `ListRequisitions` while retaining its
other limits. Add a principal override containing only that method with
`maximum_request_count: -1`, and omit `default_rate_limit`. Other methods use the
regular shared buckets. The Kingdom public API identifies the client by its TLS
certificate's authority key identifier. The checked-in cloud-test configuration
applies this policy to EDPA clients; the fetcher's throttle still applies.
Deploy the updated Kingdom server together with this configuration: older
servers interpret the omitted default as a blocked limit for other methods.

Page sizes are reduced only for `RESOURCE_EXHAUSTED` errors with gRPC's explicit
inbound message-size diagnostics, including decompressed response limits. Quota,
overload, and unspecified resource errors remain invocation errors and do not
shrink pages. The fetcher adds no application-level transient retry loop.
