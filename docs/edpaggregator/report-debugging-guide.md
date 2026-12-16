# Debugging a Report End-to-End

This guide helps you debug a single report that is **stuck or failed** — one that
never reaches a result — by tracing it through every stage of its lifecycle and
pointing you at the exact service logs to read at each hop.

It is scoped to *did the report complete*, not *are the numbers correct*. Debugging
a report that SUCCEEDED but whose values look wrong (measurement accuracy, noise,
or consistency of the reported figures) is a separate exercise and out of scope
here.

A report is not one thing that succeeds or fails atomically. It fans out into
metrics, then into Kingdom **measurements**, then into **requisitions** (one per
participating Event Data Provider), which are fulfilled, then computed by the
Duchies, whose results flow back into the report and are finally post-processed.
A failure at any of those stages presents as "my report isn't done" — the job is
to find *which* stage.

Two fulfillment paths exist for an EDP, and this guide covers both:

- **EDP Aggregator (EDPA):** the EDP's requisitions are grouped, persisted, and
  dispatched by requisition-fetcher, then fulfilled by results-fulfiller. Older
  deployments may still use data-watcher between storage and fulfillment.
- **Direct EDP:** the EDP runs its own data-provider server, polls the Kingdom,
  and fulfills requisitions itself.

A single measurement can mix both kinds of EDP. The Reporting, Kingdom, and
Duchy stages are common to both; only stage 4 branches.

## Measurement value diagnostics

Application flags default to disabled. Halo's committed Terraform and Kubernetes
examples and cloud-test fixtures explicitly enable value logging by default to
support diagnosis. Markets may want to disable it according to their data-access
and log-retention policies. See [Measurement value logging](/docs/edpaggregator/deployment-guide.md#measurement-value-logging)
for the deployment settings.

When value logging is disabled, fulfillment logs omit full measurement results
and dynamically chosen impression clips. Requisition identifiers, measurement types, and fulfillment
outcomes remain available for tracing progress.

To include values while debugging, start ResultsFulfiller, the EDP simulator
(including its legacy metadata runner), or the population requisition fulfiller
with `--log-measurement-values=true`. On standalone data providers, this also
enables full measurement and requisition specification logs. Choose the setting
for your market; collected logs and report-trace artifacts may contain these
values when logging is enabled.

The impression verification tool also accepts `--log-measurement-values=true`
for aggregate impression counts. Its default logs retain verification outcomes
and blob/error counts. It never logs raw impression fields from samples or
validation failures, even with the flag enabled. Failure logs retain the blob,
verification stage, and exception type.

Publisher-validation components are not yet deployed or connected to
ResultsFulfiller; runtime integration is tracked in #4476. Their library logging
requires an explicit `logMeasurementValues` constructor setting. When disabled,
logs retain validation verdicts and skip reasons while omitting counts,
deviations, and free-form publisher details.

The Reporting API server and report jobs accept the same flag for detailed
variance-calculation exceptions, which can contain measurement values. When the
flag is disabled, logs retain the metric identifier and failure type.

Post-processing has a separate opt-in flag, `--log-noise-correction-values`,
which also controls exception details during processing and result writeback.

## Golden rule: trace one report, in order

Pick one report, walk it down the lifecycle, and stop at the first stage that is
broken. Do not start by counting states across all rows — that conflates stale
work from other reports with yours. Carry concrete identifiers down the chain: the
report name, then its metrics, then the Kingdom `ExternalMeasurementId`s, then a
specific requisition. Read the databases and the service logs; do not infer
pipeline state from CI job status.

## Debugging in production: many requisitions in flight

In a live environment the pipeline is **never idle** — hundreds of requisitions
from many reports are always being fetched, dispatched, computed, and fulfilled in
parallel. That breaks the intuitions a quiet test environment gives you, and it
changes *how* you use every tool below:

- **Aggregate views are meaningless.** "How many requisitions are unfulfilled",
  "is the DLQ empty", "is the MIG at zero" tell you nothing — in prod the answer is
  always "many", "no", and "no". A DLQ with messages, a non-zero MIG, and thousands
  of `STORED`/`FULFILLED` rows are all normal steady state, not a diagnosis.
- **You must isolate _your_ work by identifier, not by recency.** `ORDER BY
  CreateTime DESC LIMIT n` returns other reports' rows. Filter every query, log
  search, DLQ scan, and trace by concrete IDs you carry down the chain:
  - Kingdom: the measurement's `ExternalMeasurementId` and its
    `ExternalRequisitionId`s.
  - EDPA: the requisition resource name (`CmmsRequisition`) and its `GroupId`.
  - Reporting: the report / metric name and the `CmmsMeasurementId` link.
- **Use trace labels and structured logs together.** The Cloud Trace v1 read API
  returns spans and their searchable labels, but not OpenTelemetry span events or
  status. ResultsFulfiller therefore puts durable correlation and final outcome
  fields such as `xmm.requisition.name`, `xmm.edpa.group_id`,
  `xmm.lifecycle.stage`, and `xmm.outcome` on the span itself. Structured logs
  provide the detailed chronological evidence. A missing span is not proof that a
  stage did not run because export and sampling still apply.
- **Creation failures use the earliest stable identity.** Before a Metric or
  Measurement resource exists, Reporting and Kingdom emit
  `xmm.metric.request_id` or `xmm.measurement.request_id`; `report-trace` resolves
  those request IDs from the Reporting database and uses them to attribute the
  failed child. BasicReport creation becomes correlatable once both a valid
  parent and non-empty BasicReport ID are present. Failures before that boundary
  cannot be found from a BasicReport name alone.
- **Failure labels are intentionally safe and compact.** Producer spans and
  structured post-processing logs retain `xmm.outcome=failed` and a bounded
  `xmm.error.type`. gRPC failures also retain a stable `xmm.error.code` such
  as `grpc.PERMISSION_DENIED`, including when the gRPC exception is wrapped.
  Exception messages and stack traces remain in the source system rather than
  the portable artifact.
- **Logs still matter, but isolation is component-dependent — and harder.** Don't
  skip them (an exception stack trace is often only in the logs), but know what is
  greppable where:
  - **requisition-fetcher, data-availability, cleanup** log lines
    generally carry an identifier you can grep — report ID, data-provider name,
    requisition name, or blob path (e.g. the fetcher logs
    `Failed to process report <reportId> for <dp>`). Filter the log query by your
    report ID / data-provider / blob path.
  - **results-fulfiller** logs are sparse and mostly *not* tagged with the
    requisition — the TEE runtime logs the **WorkItem name** and pub/sub `ackId`
    per message (`Processing WorkItem: <name>`) and SEVERE stack traces name the
    model line or blob, but most per-requisition detail lives in the trace, not the
    log. To find your requisition in the logs you generally have to pivot: get its
    WorkItem name / processing time from the trace (or its `GroupId`/blob path from
    Spanner), then narrow the log query to that WorkItem name or to a tight
    **time window** around when it was processed, and match on the error signature.
    Treat either source alone as incomplete evidence; use resource IDs to join
    trace labels, logs, and persisted state.

The stage-by-stage playbook below gives idle-friendly example queries (a bare
`ORDER BY CreateTime DESC` to eyeball a fresh run); in production, always add the
`WHERE <your-id>` filter and lean on the identifiers and traces above.

## Print a report timeline with `report-trace`

The `ReportTrace` operator CLI resolves a BasicReport to its generated Report,
metrics, and Kingdom measurements. It searches Cloud Trace and Cloud Logging
using that resource chain, then performs bounded correlation-expansion rounds
with Requisition, EDPA group, WorkItem, and Duchy computation identifiers found
in spans or structured logs. It writes matching spans and log entries in
timestamp order, which is usually the fastest first step before using the
stage-specific queries below.

If the BasicReport-to-Report linkage write did not complete, the tool uses the
BasicReport's stable Report creation request ID to recover the Report from
Reporting storage. If Kingdom created a Measurement but Reporting did not save
its Measurement ID, the tool can promote the name from a successful
`measurement_creation` event carrying the same
`xmm.measurement.request_id`, then resolve that Measurement's Kingdom route.
The artifact labels these identifiers as request-ID- or telemetry-recovered so
their provenance is explicit.

Run it with Application Default Credentials impersonating the dedicated
read-only report-trace operator service account. Configure the deployment's
`report_trace_operators` tfvar with the IAM members allowed to impersonate
that account. If telemetry is stored outside the CMMS project, also list those
project IDs in `report_trace_observability_projects`. Terraform grants the
service account read access to Reporting Spanner and Postgres, Cloud Logging,
and Cloud Trace; it does not grant mutation access to Reporting storage.

For the Halo dev, head, and QA deployments, set the
`REPORT_TRACE_OPERATOR_MEMBERS_JSON` environment secret to a JSON object
mapping stable, opaque aliases such as `operator-1` to IAM principals. Terraform
shows the aliases in plan output. Declare each principal once across the
secret and `report_trace_operators`. Use `{}` for an environment with no private
grants.

After applying Terraform, create impersonated Application Default Credentials
and read the exact Cloud SQL IAM username from the outputs:

```bash
cd src/main/terraform/gcloud/cmms
CMMS_PROJECT_ID="<CMMS_PROJECT_ID>"
REPORT_TRACE_SERVICE_ACCOUNT="$(terraform output -raw report_trace_operator_service_account_email)"
REPORT_TRACE_POSTGRES_USER="$(terraform output -raw report_trace_operator_postgres_user)"
gcloud auth application-default login \
  --impersonate-service-account="$REPORT_TRACE_SERVICE_ACCOUNT" \
  --billing-project="$CMMS_PROJECT_ID"
```

Use `$REPORT_TRACE_POSTGRES_USER` for `--postgres-user` below. The token identity
and Postgres IAM username must match; using the Reporting server's database
username with an operator's token fails authentication. The command separately
uses the MeasurementConsumer's mTLS identity and API key to read its
Measurements and Requisitions from the Kingdom public API.

`report-trace` is an operator CLI, not a continuously deployed service. Build
and run it from a trusted administrative environment with network access to the
Reporting databases and Kingdom public API. Keep the MeasurementConsumer key,
certificate, and API key outside the source checkout, and write artifacts to an
operator-controlled directory.

First create a complete topology config for the deployment. Every DataProvider
that can appear on a traced Requisition must have an explicit route:

```textproto
data_provider_routes {
  data_provider: "dataProviders/<DIRECT_EDP_DATA_PROVIDER_ID>"
  route: DIRECT_EDP
}
data_provider_routes {
  data_provider: "dataProviders/<EDPA_DATA_PROVIDER_ID>"
  route: EDPA
}
```

`EDPA` means the RequisitionFetcher-to-Secure-Computation WorkItem path.

```bash
SPANNER_DISABLE_BUILTIN_METRICS=true \
bazel run \
  //src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/gcloud/spanner/tools:ReportTrace \
  -- \
  --observability-project=<REPORTING_PROJECT_ID> \
  --observability-project=<KINGDOM_PROJECT_ID> \
  --observability-project=<EDPA_PROJECT_ID> \
  --observability-project=<DUCHY_PROJECT_ID> \
  --basic-report=measurementConsumers/<MC_ID>/basicReports/<BASIC_REPORT_ID_1> \
  --basic-report=measurementConsumers/<MC_ID>/basicReports/<BASIC_REPORT_ID_2> \
  --output-dir=/tmp/report-traces \
  --spanner-project=<PROJECT_ID> \
  --spanner-instance=<SPANNER_INSTANCE> \
  --spanner-database=reporting \
  --postgres-cloud-sql-connection-name=<PROJECT_ID>:<REGION>:<CLOUD_SQL_INSTANCE> \
  --postgres-database=reporting-v2 \
  --postgres-user="$REPORT_TRACE_POSTGRES_USER" \
  --kingdom-public-api-target=<KINGDOM_PUBLIC_API_TARGET> \
  --kingdom-public-api-cert-host=<KINGDOM_PUBLIC_API_CERT_HOST> \
  --tls-cert-file=<MEASUREMENT_CONSUMER_TLS_CERT_FILE> \
  --tls-key-file=<MEASUREMENT_CONSUMER_TLS_KEY_FILE> \
  --cert-collection-file=<KINGDOM_ROOT_CERT_COLLECTION_FILE> \
  --kingdom-api-key=<MEASUREMENT_CONSUMER_API_KEY> \
  --topology-config-file=<REPORT_TRACE_TOPOLOGY_TEXTPROTO> \
  --collection-deadline=PT6M \
  --trace-max-concurrency=8 \
  --trace-quota-units-per-second=4.0 \
  --logging-requests-per-second=0.5 \
  --max-correlation-values=500 \
  --max-trace-ids=500
```

The tool does not need to export Spanner client metrics. Disabling them keeps
the operator identity read-only and avoids irrelevant metric-export warnings.

Repeat `--basic-report` to collect a batch. `--output-dir` is required for a
batch and produces one path-safe Markdown file per distinct BasicReport. It can
also be used with one BasicReport. Without `--output-dir`, a single BasicReport
is written to standard output. The default end time is the current time. Repeat
`--observability-project` for every project that receives telemetry from a
component in the path. The legacy `--project` spelling remains an alias for a
single centrally routed observability project; it is not the Spanner project.
`--topology-config-file` is required in BasicReport mode and supplies a
`ReportTraceTopologyConfig` textproto. This topology is operator-supplied
because the Kingdom knows the DataProvider and selected protocol, but not the
implementation behind that DataProvider. `ROUTE_UNSPECIFIED`, invalid
DataProvider resource names, and duplicate DataProvider entries are invalid and
cause the command to fail before collection.

The config is expected to describe the complete deployment topology. If an
otherwise valid config omits a DataProvider encountered on a Kingdom
Requisition, collection continues: the affected route and lifecycle operations
are `UNKNOWN`, the artifact is `PARTIAL`, and the warning names the missing
DataProvider. The command exits nonzero unless `--allow-partial` is supplied.
This preserves the telemetry artifact without incorrectly treating an unlisted
provider as a direct EDP. Kingdom lookup is bounded by
`--kingdom-resolution-timeout`, `--kingdom-max-concurrency`, and
`--kingdom-max-attempts`; a partial or failed lookup does not prevent telemetry
collection.

The resolved-route section lists only DataProviders referenced by the resolved
Requisitions for that report. The topology file remains exhaustive even though
unrelated configured DataProviders are not repeated in each artifact.

Report collection is also bounded independently for each requested report.
`--collection-deadline` is the total budget for Reporting resource resolution,
Kingdom route resolution, and telemetry collection, while
`--trace-max-concurrency` bounds simultaneous Cloud Trace HTTP requests, and all
Cloud Trace request types share one quota limiter per project. Each ListTraces
request consumes 25 units and each GetTrace request consumes one unit;
`--trace-quota-units-per-second` controls their combined rate.
`--logging-requests-per-second` independently limits Cloud Logging queries.

Before choosing those two rates, inspect the effective read quotas in **every**
project supplied with `--observability-project`. The operator needs
`serviceusage.quotas.get`; the already-required
`roles/serviceusage.serviceUsageConsumer` role includes that permission. The
following commands show the effective quota metrics for one project as the
same service account used by the CLI:

```bash
gcloud alpha services quota list \
  --impersonate-service-account="$REPORT_TRACE_SERVICE_ACCOUNT" \
  --consumer=projects/<OBSERVABILITY_PROJECT_ID> \
  --service=cloudtrace.googleapis.com

gcloud alpha services quota list \
  --impersonate-service-account="$REPORT_TRACE_SERVICE_ACCOUNT" \
  --consumer=projects/<OBSERVABILITY_PROJECT_ID> \
  --service=logging.googleapis.com
```

The CLI charges Cloud Logging reads to each corresponding observability
project instead of the credential's default consumer project. Its execution
identity therefore also needs `serviceusage.services.use` on every
observability project.

Set `--trace-quota-units-per-second` below the smallest applicable Cloud Trace
read limit divided by 60, with headroom for other readers. Set
`--logging-requests-per-second` below both the smallest project read limit and
the per-user read limit, divided by 60. The defaults reserve headroom for a
Cloud Trace limit of 300 units per minute and a Cloud Logging limit of 60 read
requests per minute, but those are not universal deployment values. Repeat the
quota check whenever the project list or execution identity changes.

Readers within one CLI invocation share their per-project limiters. Separate
CLI processes do not coordinate with one another, so avoid parallel invocations
or divide the available quota budget across them. A higher concurrency value
does not bypass the rate limit; it only overlaps requests after permits become
available.

Cloud Trace HTTP 429 and any `RESOURCE_EXHAUSTED` response from Cloud Logging,
Reporting resolution, or Kingdom route resolution are hard per-report failures,
even with `--allow-partial`, because the resulting artifact cannot establish
that collection was complete. Retry at a lower rate.
`--max-correlation-values` and `--max-trace-ids` cap graph expansion even when
a failed report exposes an unusually large number of descendants. Reaching any
of these bounds writes a `PARTIAL` artifact and continues with the next
BasicReport in the batch. The defaults shown above are also the CLI defaults.

By default, the artifact contains complete application log payloads, including
INFO messages, error messages, and stack traces. It omits entries produced by
the generic verbose gRPC interceptor when the payload contains the interceptor's
gRPC request/response preamble. When a logging backend ingests a multiline
payload as separate entries, the tool suppresses continuations only while they
share the same logger and log-stream context as that preamble. A continuation-shaped entry whose
source or surrounding request context cannot be established safely is omitted and makes the
artifact `PARTIAL`. Ordinary structured lifecycle logs and application messages with reliable
non-gRPC context remain visible.
gRPC payloads can contain
credentials and encrypted request data. Application logs must still follow the
normal policy of not logging sensitive data.

Use `--include-grpc-payloads` only for a locally controlled investigation. The
resulting artifact is marked `ALL-LOG-PAYLOADS; SENSITIVE` and can contain API
keys, credentials, and complete request or response messages. Review it before
sharing.

Do not infer an application failure from the displayed Cloud Logging severity
alone. GKE assigns `ERROR` to container stderr, and Java's verbose gRPC logger
can write ordinary `INFO` request and response dumps there. These entries are
excluded unless `--include-grpc-payloads` is set. Use correlated `xmm.outcome`
or gRPC status evidence when classifying an application failure.

The artifact reports collection completeness (`COMPLETE`, `PARTIAL`, or
`FAILED`) separately from the report's execution outcome (`SUCCEEDED`, `FAILED`,
`REFUSED`, `IN_PROGRESS`, or `UNKNOWN`). Zero telemetry, missing stages, and a
stage with only a `started` outcome are never reported as complete. Source
failures and truncation also make collection partial or failed.
`--allow-partial` changes only the process exit code for `PARTIAL`; it does not
change the completeness written into the artifact and never masks `FAILED`.
`--limit` controls the maximum retained spans and log entries. Each concrete
Cloud Logging query reads only its newest bounded window; error and terminal
evidence are prioritized within that window, but an older error outside it may
be omitted. Truncated output is always marked partial. Set `--limit=0` to collect
all matching entries.

Application errors and warnings are summarized near the top of the artifact,
with stack frames collapsed for readability. The complete messages and stack
traces remain in the chronological timeline. This makes refusal causes and
other actionable failures visible without treating generic gRPC payload
fragments written to stderr as application errors.

`COMPLETE` describes the evidence collection, not whether the report succeeded.
For a terminal failure or refusal, the artifact marks downstream operations that
could not run as `SKIPPED_AFTER_FAILURE` or `SKIPPED_AFTER_REFUSAL`. A fully
observed unsuccessful execution can therefore be `COMPLETE` with an execution
outcome of `FAILED` or `REFUSED`; genuinely missing evidence still makes it
`PARTIAL`. A refused Requisition skips the EDPA dispatch and processing stages
only when `requisition_refusal` telemetry identifies RequisitionFetcher as the
origin. A ResultsFulfiller-origin refusal still requires dispatch, WorkItem, and
fulfiller evidence. If the refusal origin cannot be established, those stages
remain `UNKNOWN`.

The CLI uses the Kingdom as the authoritative source for every resolved
Measurement's state, selected protocol, Requisitions, and expected Duchy
participants. Its route table marks the Duchy path `NOT_APPLICABLE` for direct
Measurements and requires separate Herald and mill evidence for every expected
Measurement × Duchy participant on MPC Measurements. If Kingdom does not expose
the participant set yet, that branch is `UNKNOWN` rather than inferred from an
observed Duchy. The CLI marks RequisitionFetcher dispatch, WorkItem publication,
WorkItem processing, and ResultsFulfiller stages required only for Requisitions
whose topology route is `EDPA`; those stages are `NOT_APPLICABLE` for
`DIRECT_EDP` Requisitions. The fetcher's dispatch evidence supplies the
Requisition, EDPA group, and WorkItem link used to attribute publication and
processing evidence back to each Requisition in its group. Direct-EDP execution
is shown explicitly as `EXTERNAL_NOT_OBSERVED`: Kingdom or Duchy acceptance is
still evaluated, but producer-side direct-EDP telemetry is outside the tool's
observability perimeter.

For every MPC Requisition, regardless of whether the DataProvider is direct or
EDPA-managed, the artifact separately requires the Duchy's local acceptance and
persistence stage (`duchy_requisition_acceptance`) and its subsequent Kingdom
fulfillment update (`duchy_requisition_kingdom_fulfillment`). Both stages carry
the canonical public Requisition name and the accepting Duchy ID. This
distinguishes a missing upload, a Duchy rejection or storage failure, and a
failure forwarding the accepted fulfillment to the Kingdom. These stages are
`NOT_APPLICABLE` for direct Measurements.

Lifecycle coverage is evaluated for each expected Metric, Measurement,
Requisition, and applicable Duchy participant. Direct result acceptance is
required per Requisition at the Kingdom Requisitions API. MPC result acceptance
is instead required once per Measurement/computation at the Kingdom system API.
For a cancelled Measurement, `measurement_cancellation` records whether the
Kingdom accepted an API-requested or retention-policy cancellation. When a
Duchy stage reports a permanent failure, the artifact also requires
`kingdom_participant_failure_acceptance`; a transient failure requires
`kingdom_computation_log_entry_acceptance` for the same stage attempt. Routine
computation status entries do not satisfy this requirement. Participant
requisition-parameter and confirmation updates are shown when observed but are
not required for protocols that do not perform those operations. Failures which
occur after the local computation is already terminal, or while determining how
to handle an error, do not require a second Kingdom mutation.
For a refused Requisition, the separate
`kingdom_requisition_refusal_acceptance` stage records whether the Kingdom
accepted or rejected that refusal; direct result acceptance is then
`SKIPPED_AFTER_REFUSAL`. A durable terminal Kingdom state resolves retry order
only when matching accepted telemetry was collected: a later rejected duplicate
does not override an earlier accepted operation, while durable state by itself
does not manufacture missing evidence.
Evidence for one child does not satisfy another child. If observed telemetry for
an operation does not identify the child resource, that child operation is
`UNKNOWN`. Metric request IDs that do not resolve to Metrics and Measurement
request IDs that do not yet have Kingdom Measurement IDs are emitted as
individual unresolved children. Failed or partial Reporting and Kingdom lookups,
and missing topology entries, leave only the affected branches `UNKNOWN` and
make the artifact partial. A successful BasicReport's durable availability is
required; an observed
`basic_report_api_fetch` is shown as optional evidence because fetching the
result is not part of producing it.
When report assembly, noise correction, or processed-result writeback requires
the BasicReport to be marked `FAILED`, `basic_report_failure_writeback` is a
required final-disposition stage. A missing or failed writeback remains visible
even if another durable resource has already reached a terminal state.

Reporting can reuse a Metric, and its Measurements, from an older BasicReport.
The resolver identifies this from the Metric's immutable originating
`basic_report` (or its legacy `containing_report`). Historical creation and
execution stages are shown as `REUSED`, rather than `MISSING` outside the new
BasicReport's collection window. The new Report's Metric result synchronization,
result assembly, post-processing, writeback, and durable BasicReport availability
remain required.

If durable resource resolution fails after the CLI validates the BasicReport
name, the CLI records the Reporting resolver as a failed source and still
queries Trace and Logging using the requested BasicReport name. Any recovered
evidence is written to a `PARTIAL` artifact instead of being discarded.

If the BasicReport database is unavailable but the generated Report name is
known, the break-glass direct mode needs only observability permissions:

```bash
bazel run \
  //src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/gcloud/spanner/tools:ReportTrace \
  -- \
  --observability-project=<PROJECT_ID> \
  --report=measurementConsumers/<MC_ID>/reports/<REPORT_ID> \
  --start-time=<RFC3339_START_TIME>
```

Direct `--report` mode cannot reconstruct the authoritative Metric,
Measurement, Requisition, protocol, or Duchy graph. It is intended only for
discovery during a Reporting database outage and normally produces a `PARTIAL`
artifact. Use `--basic-report` for completeness evaluation.

The stable correlation key is the full `BasicReport` resource name in
`xmm.basic_report.name`. Reporting copies it through the generated `Report` and
`Metric` into `MeasurementSpec.ReportingMetadata.basic_report`. Kingdom stores
that signed spec unchanged and includes it in the requisitions and system
computation it creates. The Kingdom system `Computation` also carries the
canonical Measurement resource name into each Duchy. EDPA writes the
BasicReport and Report names into each grouped-requisitions payload. In the
direct-dispatch configuration, RequisitionFetcher emits one dispatch outcome
span per Requisition with the group and deterministic WorkItem names, and
persists W3C trace context in the WorkItem so the TEE processing span can
continue the fetcher's trace across the durable queue boundary. The WorkItem
publication runner records `xmm.lifecycle.stage=work_item_publication` when it
publishes the durable outbox record to Pub/Sub. Herald and all mills, including
LLv2, Reach-Only LLv2, HMSS, and TrusTEE, label their spans with the canonical
Measurement name, computation name, and local Duchy ID. Herald uses
`xmm.lifecycle.stage=duchy_computation` for durable computation status. The
Kubernetes `MillJobScheduler` uses `xmm.lifecycle.stage=duchy_mill_dispatch`
when launching LLv2, Reach-Only LLv2, or HMSS jobs; TrusTEE uses a persistent
MIG worker and does not have this scheduling stage. Mills use
`xmm.lifecycle.stage=duchy_stage_attempt` for an individual stage-processing
attempt. The Duchy RequisitionFulfillment service records the
public Requisition name and local Duchy ID separately for local acceptance and
the subsequent Kingdom update. The post-processing/noise-correction job prefixes
its logs while processing a BasicReport with `xmm.basic_report.name`,
`xmm.report.name`, lifecycle stage, and outcome.

EDPA route tracing requires the direct RequisitionFetcher dispatcher described
in the deployment guide.

The CLI searches Cloud Trace and Cloud Logging using the resolved BasicReport,
Report, Metric, and Measurement identifiers, plus unresolved Metric and
Measurement creation request IDs. It then performs up to four
correlation-expansion rounds: allowlisted Report, Metric, Measurement,
Requisition, group, WorkItem, and computation identifiers found in either spans
or structured logs are queried in both systems, and newly found trace IDs are
fetched from every configured observability project. Cycles are de-duplicated.
Reaching the round limit marks the artifact partial. If one API or project is
unavailable, the artifact records the missing coverage and the command fails
unless `--allow-partial` was explicitly specified.

No trace can prove an operation that crashed before its telemetry was exported,
or correlate a failure that occurred before any BasicReport or creation-request
identity existed. Missing evidence is therefore reported as `UNKNOWN` or
`MISSING`, not as proof that the operation never ran.

## Print a VID-labeling timeline with `vid-labeling-trace`

The `VidLabelingTrace` operator CLI starts from one or more
`RawImpressionUpload` resource names and follows only upload-scoped durable
resources and trace identities. It renders separate memoized and non-memoized
model-line routes through upload registration, dispatch, assignment and rank
when applicable, labeling, DataWatcher, ImpressionMetadata, and availability
publication. Evidence completeness and the latest execution outcome are
reported independently so a truncated telemetry query is not mistaken for a
pipeline failure.

Configure `VID_LABELING_TRACE_OPERATORS` with the IAM members allowed to
impersonate the dedicated VID-labeling trace operator, and list any additional
telemetry projects in `VID_LABELING_TRACE_OBSERVABILITY_PROJECTS`. The identity
has Logging Viewer, Cloud Trace Viewer, Service Usage Consumer, and object-viewer
access to the VID-labeling storage bucket. It has no direct database, write, or
KMS-decrypt role. The command uses distinct mutual-TLS identities for the EDPA,
Secure Computation control-plane, and Kingdom APIs. After applying Terraform,
create impersonated Application Default Credentials and run:

```bash
VID_LABELING_TRACE_SERVICE_ACCOUNT="$(terraform output -raw vid_labeling_trace_operator_service_account_email)"
gcloud auth application-default login \
  --impersonate-service-account="$VID_LABELING_TRACE_SERVICE_ACCOUNT" \
  --billing-project=<CMMS_PROJECT_ID>
bazel run \
  //src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/gcloud/spanner/tools:VidLabelingTrace \
  -- \
  --observability-project=<EDPA_PROJECT_ID> \
  --observability-project=<SECURE_COMPUTATION_PROJECT_ID> \
  --edpa-public-api-target=<EDPA_PUBLIC_API_TARGET> \
  --control-plane-api-target=<CONTROL_PLANE_API_TARGET> \
  --kingdom-public-api-target=<KINGDOM_PUBLIC_API_TARGET> \
  --tls-cert-file=<DATA_PROVIDER_TLS_CERT_FILE> \
  --tls-key-file=<DATA_PROVIDER_TLS_KEY_FILE> \
  --cert-collection-file=<ROOT_CERT_COLLECTION_FILE> \
  --control-plane-tls-cert-file=<CONTROL_PLANE_TLS_CERT_FILE> \
  --control-plane-tls-key-file=<CONTROL_PLANE_TLS_KEY_FILE> \
  --control-plane-cert-collection-file=<ROOT_CERT_COLLECTION_FILE> \
  --kingdom-tls-cert-file=<KINGDOM_TLS_CERT_FILE> \
  --kingdom-tls-key-file=<KINGDOM_TLS_KEY_FILE> \
  --kingdom-cert-collection-file=<ROOT_CERT_COLLECTION_FILE> \
  --gcs-project=<EDPA_PROJECT_ID> \
  --raw-impression-upload=dataProviders/<DATA_PROVIDER_ID>/rawImpressionUploads/<UPLOAD_ID> \
  --authoritative-source-timeout=PT2M \
  --logging-source-timeout=PT2M \
  --trace-source-timeout=PT2M \
  --trace-quota-units-per-second=4.0 \
  --logging-requests-per-second=0.5 \
  --upload-timeout=PT10M \
  --work-item-page-limit=100 \
  --output-dir=/tmp/vid-labeling-traces
```

To inspect dispatch before an upload record exists, replace
`--raw-impression-upload` with `--data-provider`, `--done-object-uri`,
`--done-object-generation`, and `--done-object-create-time` (ISO-8601 creation
time of that exact GCS generation). Lookup computes DataWatcher's deterministic
task name and uses GetWorkItem, independently of global history and the inventory
page limit. Only the object-path hash is rendered.

Ordinary dispatch requires no recovery flags. To also inspect an authorized
recovery intent, supply both `--dispatch-source-upload` and
`--dispatch-healing-operation` with its immutable resource names. Lookup reads
at most two task names and lists attempts only for tasks found. It does not
discover unspecified recovery intents from mutable object metadata.
`--dispatch-data-watcher-identifier` defaults to `vid-labeling-dispatch`;
override it when the admitting watched-path configuration uses another identifier.
Upload lookup obtains source creation time from the upload; supply the same
recovery flags to identify an authorized historical replay intent.
Missing identity or failed RPCs leave lookup incomplete, rather than certifying
absence. Stored task/attempt states remain separate from telemetry completeness.

Repeat `--raw-impression-upload` for a batch. Each upload is isolated into a
path-safe Markdown artifact, and one malformed or failed upload does not stop
the remaining batch. The command exits nonzero for incomplete evidence unless
`--allow-partial` is set. Output is restricted to allowlisted operational
metadata; raw log payloads, object URIs, and payload contents are not rendered.
The source table reports separate EDPA, Secure Computation, Kingdom-route,
GCS/availability, Cloud Logging, and Cloud Trace status, duration, and counts.
Telemetry rows are split by observability project. Their counts include physical
Logging filter/page calls, Trace List/Get calls, retries, and Trace quota units.
The Logging client transport is configured with retries disabled so every retry
passes through the collector's shared limiter and physical counters.
The Trace rate cannot exceed the service limit of 5 quota units per second per
project, and the Logging rate cannot exceed 1 request per second per project.
These limits are enforced within one CLI process. Concurrent CLI processes do
not coordinate their quota budgets, so do not run overlapping collectors
against the same observability project.
Reaching the WorkItem page limit is reported as `truncated`; unseen WorkItems
remain unresolved rather than being reported as missing.

## Lifecycle overview

```
S1  Report created (Reporting public API)
      Report or BasicReport validated, persisted; metrics enumerated.
        └ container: reporting-v2alpha-public-api-server  (+ internal, access)

S2  Metrics → Kingdom Measurements (Reporting "measurement supplier")
      Each RUNNING metric's measurements are created in the Kingdom.
        └ container: reporting-v2alpha-public-api-server

S3  Measurement → Requisitions (+ params)  [Kingdom]
      Measurement starts PENDING_REQUISITION_PARAMS. For computed protocols
      (LLv2, HMSS, TrusTEE) the Duchies must set participant requisition params;
      only then does the measurement become PENDING_REQUISITION_FULFILLMENT and
      requisitions become UNFULFILLED (visible to EDPs). Direct-protocol
      measurements skip straight to PENDING_REQUISITION_FULFILLMENT.
      Kingdom system API spans record participant parameter, confirmation,
      failure, and transient-log-entry acceptance without copying log messages
      into trace attributes.
        └ containers: v2alpha-public-api-server, system-api-server,
                      gcp-kingdom-data-server

S4  Requisitions fulfilled  (per EDP — two branches)
      A) EDP Aggregator: requisition-fetcher → results-fulfiller
      B) Direct EDP: EDP polls Kingdom, calls FulfillDirectRequisition (direct)
         or streams FulfillRequisition to a Duchy (computed: LLv2/HMSS/TrusTEE)

S5  Computation  [Duchies; computed protocols only — LLv2, HMSS, TrusTEE]
      LLv2/HMSS: herald picks up the computation; mills run multi-round crypto
      across worker1, worker2, aggregator. TrusTEE: a single aggregator Duchy
      computes in a Confidential Space TEE (a MIG, not a mill Job). The aggregator
      reports the result to the Kingdom. Measurement → SUCCEEDED.
        └ containers: <duchy>-herald-daemon, <duchy>-mill-job-scheduler,
                      <duchy>-llv2-mill / <duchy>-hmss-mill (LLv2/HMSS),
                      TrusTee mill MIG instances (TrusTEE),
                      <duchy>-computation-control-server, <duchy>-internal-api-server

S6  Results sync + post-processing  [Reporting]
      Metric/report results are synced from the Kingdom lazily on read. For a
      BasicReport, once the Report SUCCEEDS the results are post-processed
      (noise correction / consistency) and the BasicReport → SUCCEEDED.
        └ containers: reporting-v2alpha-public-api-server (sync on read),
                      report-result-post-processor (cronjob, incl. init
                      container basic-reports-reports)
```

Direct-protocol measurements skip S5 (the result is available at fulfillment).
Only BasicReports go through the S6 post-processor; a plain Report is "done" when
all its metrics succeed.

## State enums

**Kingdom `Measurement.State`** (`internal/kingdom/measurement.proto`):

| # | Name | Meaning |
|---|------|---------|
| 1 | `PENDING_REQUISITION_PARAMS` | awaiting participant params from Duchies |
| 2 | `PENDING_REQUISITION_FULFILLMENT` | requisitions available, awaiting EDP fulfillment |
| 3 | `PENDING_PARTICIPANT_CONFIRMATION` | all requisitions fulfilled |
| 4 | `PENDING_COMPUTATION` | Duchies computing |
| 5 | `SUCCEEDED` | terminal, has a result |
| 6 | `FAILED` | terminal |
| 7 | `CANCELLED` | terminal |

When reading the raw integer `State` column in Spanner, note that the terminal
success value is `5` (`SUCCEEDED`); `6` and `7` are the failure/cancel states.

**Kingdom `Requisition.State`** (nested in `measurement.proto`):

| # | Name |
|---|------|
| 1 | `PENDING_PARAMS` (not yet visible to EDPs) |
| 2 | `UNFULFILLED` |
| 3 | `FULFILLED` |
| 4 | `REFUSED` |
| 5 | `WITHDRAWN` |

**Kingdom `ComputationParticipant.State`** (`internal/kingdom/computation_participant.proto`):

| # | Name |
|---|------|
| 1 | `CREATED` (Duchy has not set params yet) |
| 2 | `REQUISITION_PARAMS_SET` |
| 3 | `READY` |
| 4 | `FAILED` (parent Measurement → FAILED) |

**EDPA `RequisitionMetadata.State`** (`edpaggregator/v1alpha/requisition_metadata.proto`; the internal enum in `requisition_metadata_state.proto` has the same numbers with `REQUISITION_METADATA_STATE_` prefixes):

| # | Name |
|---|------|
| 1 | `STORED` (fetched, not yet fulfilled) |
| 2 | `QUEUED` |
| 3 | `PROCESSING` |
| 4 | `FULFILLED` |
| 5 | `REFUSED` |
| 6 | `WITHDRAWN` |

**Reporting `BasicReport.State`** (`internal/reporting/v2/basic_report.proto`):

| # | Name |
|---|------|
| 1 | `CREATED` |
| 2 | `REPORT_CREATED` |
| 3 | `UNPROCESSED_RESULTS_READY` (waiting for the post-processor) |
| 4 | `SUCCEEDED` |
| 5 | `FAILED` |
| 6 | `INVALID` |

Public-API requisition states (via `grpcurl`) are the human-readable
`UNFULFILLED` / `FULFILLED` / `REFUSED`.

## The two reporting stores (and how to hop between them)

The reporting internal API server is backed by **two databases**, and which one a
row lives in determines how you inspect it. Knowing this is what lets you localize
a break at the reporting layer.

- **Postgres** (Cloud SQL, database `reporting-v2`) holds the classic v2 entities:
  **Reports, Metrics, ReportingSets, MetricCalculationSpecs, ReportSchedules**, and
  the reporting-side **Measurements** bookkeeping table. Query it with a Postgres
  client (`psql` / Cloud SQL), **not** `gcloud spanner`. In practice you usually
  inspect Reports/Metrics via the reporting public API (get/list) rather than the
  DB directly; go to Postgres when you need the raw row (e.g. a Metric stuck
  `RUNNING`, or the `CmmsMeasurementId` link).
- **Spanner** (database `reporting`) holds the BasicReport / result entities:
  **BasicReports, ReportResults, ReportingSetResults, ReportingWindowResults**.
  The `gcloud spanner databases execute-sql reporting ...` pattern used elsewhere
  in this guide **does** apply here.

**The cross-store join key is `CmmsMeasurementId`.** When the reporting service
creates a Kingdom measurement it stores that measurement's resource ID in the
Postgres `Measurements` table (`CmmsMeasurementId`, plus a reporting-side `State`).
That value is the Kingdom measurement's resource name — i.e. it maps to the
Kingdom's `ExternalMeasurementId`. So a full report trace hops stores like this:

```
Report / Metric               → Postgres  (reporting-v2): Reports, Metrics, MetricMeasurements
  └ Metric's Measurements      → Postgres: Measurements.CmmsMeasurementId + State
      └ that CmmsMeasurementId  → Kingdom Spanner (kingdom): Measurements.ExternalMeasurementId, Requisitions, ...
BasicReport / results          → Spanner   (reporting): BasicReports, ReportResults, ...
```

When a report is stuck, this tells you where to look: no `CmmsMeasurementId` set
on a Postgres `Measurements` row → the break is at S2 (measurement never created
in the Kingdom); `CmmsMeasurementId` set but the Kingdom row stuck → S3–S5; Kingdom
`SUCCEEDED` but the reporting `Measurements.State` not updated → the read-time sync
(S2/S6) hasn't run or failed; a BasicReport stuck in Spanner at
`UNPROCESSED_RESULTS_READY` → the post-processor (S6).

## Which log to read (container reference)

GKE services log to `k8s_container`; Cloud Functions to `cloud_run_revision`; the
results-fulfiller (a Confidential-VM MIG) to `gce_instance` / the
`edpa.results_fulfiller` log name. Container name = `<deployment>-container`.
Cluster names are environment-specific except where fixed in code (the reporting
cluster is `reporting-v2`; duchy identities are `worker1` / `worker2` /
`aggregator`). Confirm cluster and namespace names for your environment.

| Subsystem | Component | Container / log target |
|-----------|-----------|------------------------|
| Reporting | public v2alpha API (report/metric/basic-report services, read-time sync) | `reporting-v2alpha-public-api-server-container` (cluster `reporting-v2`) |
| Reporting | internal API (Postgres + reporting Spanner) | `postgres-internal-reporting-server-container` |
| Reporting | authz | `access-public-api-server-container`, `access-internal-api-server-container` |
| Reporting | report scheduling (creates scheduled reports) | `report-scheduling-container` (cronjob) |
| Reporting | **post-processor** (+ init `basic-reports-reports`) | `report-result-post-processor-container` (cronjob) |
| Kingdom | public v2alpha API (create measurement, list/fulfill requisitions) | `v2alpha-public-api-server-container` |
| Kingdom | system API (Duchy-facing: set params, confirm, set result) | `system-api-server-container` |
| Kingdom | internal data server (runs the state-machine writers) | `gcp-kingdom-data-server-container` |
| Duchy | herald (watches Kingdom, creates local computations) | `<duchy>-herald-daemon-container` |
| Duchy | mill job scheduler | `<duchy>-mill-job-scheduler-container` |
| Duchy | LLv2 / HMSS mill (crypto; runs as K8s Jobs) | `<duchy>-llv2-mill-container` / `<duchy>-hmss-mill-container` |
| Duchy | inter-duchy comms | `<duchy>-computation-control-server-container`, `<duchy>-async-computation-control-server-container` |
| Duchy | internal computations API (duchy Spanner) | `<duchy>-internal-api-server-container` |
| Duchy | requisition fulfillment endpoint (EDPs send fulfilled data here for computed protocols) | `<duchy>-requisition-fulfillment-server-container` |
| EDPA | requisition-fetcher (Kingdom → GCS + work queue) | Cloud Function `requisition-fetcher` |
| EDPA | data-availability-sync (registers impression metadata) | Cloud Function `data-availability-sync` |
| EDPA | results-fulfiller (decrypt + fulfill) | `edpa.results_fulfiller` log name (GCE MIG, `gce_instance`) |
| EDPA | requisition-/impression-metadata public API (v1alpha) | `edp-aggregator-system-api-server-container` |
| EDPA | requisition-/impression-metadata internal API (edp-aggregator Spanner) | `edp-aggregator-internal-api-server-container` |

Filter shape:

```bash
gcloud logging read \
  'resource.type="k8s_container"
   AND resource.labels.cluster_name="<CLUSTER>"
   AND resource.labels.container_name="<CONTAINER>"
   AND timestamp>="<START>"' \
  --project=<ENV> --limit=40 --format='value(timestamp,severity,textPayload,jsonPayload.message)'
```

## Telemetry: metrics and traces (check before grepping logs)

Several components are instrumented with OpenTelemetry, and where the OTEL
exporters are configured for an environment the signals go to **Cloud Monitoring**
(metrics) and **Cloud Trace** (traces). The results-fulfiller (TEE app) exports
both unconditionally (`OTEL_METRICS_EXPORTER=google_cloud_monitoring`,
`OTEL_TRACES_EXPORTER=google_cloud_trace` in its terraform); the other EDPA Cloud
Functions and the Kingdom/Duchy/Reporting services export only when their OTEL
exporter env vars are set for the environment, so confirm before relying on them.
A metric or trace often localizes a stall faster than a log grep — check these
first, then drill into logs for the stack trace.

Useful metric families (all under the `edpa.*` namespace unless noted):

| Signal | Metric | Tells you |
|--------|--------|-----------|
| Fetcher throughput/health | `edpa.requisition_fetcher.requisitions_fetched`, `edpa.requisition_fetcher.storage_writes`, `edpa.requisition_fetcher.report_failures`, `edpa.requisition_fetcher.report_refusals`, `edpa.requisition_fetcher.fetch_latency` | whether S4-A stage 2 is fetching, storing, and how many reports it is failing/refusing |
| Impression data availability | `edpa.data_availability.records_synced`, `edpa.data_availability.cmms_rpc_errors`, `edpa.data_availability.sync_duration`, `edpa.data_availability.date_count` | whether the EDP's impression metadata is being registered (a precondition for S4-A fulfillment), and Kingdom RPC errors during sync |
| Fulfillment | `edpa.results_fulfiller.requisitions_processed` (dimensioned by `status`=`success`/`failure`), `edpa.results_fulfiller.requisition_fulfillment_latency`, `edpa.results_fulfiller.report_fulfillment_latency` | whether S4-A stage 4 is processing and succeeding (`status=failure` counts failures) |
| Frequency vector clipping | `edpa.results_fulfiller.frequency_vector_impressions_clipped` | sampled TrusTEE v2 impression excess from acknowledged fulfillments in `UNNOISED` mode that meet the EDP's configured minimums, unless the EDP opts out |
| Work dispatch | RequisitionFetcher logs and `RequisitionMetadata.WorkItem` | whether S4-A dispatched a WorkItem to the results-fulfiller queue |
| Event-group sync | `edpa.event_group.sync_success`, `edpa.event_group.sync_failure`, `edpa.event_group.invalid_event_group_failure`, `edpa.event_group.sync_deleted`, `edpa.event_group.sync_latency` | event-group registration health; invalid input is counted separately from operational sync failures |
| Duchy computation | Duchy mill emits `stage_wall_clock_duration_ms`, `crypto_wall_clock_duration_ms`, `crypto_cpu_duration_ms` | S5 stage progress / where a computation spends time or stalls |

The EDPA clipping counter is a best-effort diagnostic. It exports raw sampled
impression excess to the configured metrics backend only in explicit
`UNNOISED` impression-count mode, unless
`omit_trus_tee_v2_clipping_metric: true` is set in the
[EDP's config entry](deployment-guide.md#edp-config-event_data_provider_configs).
When the EDP has
`k_anonymity_params`, both the actual number of sampled VIDs that lost
impressions and the actual number of lost impressions must meet
`min_users` and `min_impressions`, respectively. The counter uses the
clipped sample as observed; it does not scale to the population or use the
combined Trustee result to pass the minimums. Suppressed values produce no
increment. The counter is independent of `--log-measurement-values`.

The counter has no report or requisition labels, but increases over short
intervals can expose an individual fulfillment's clipped total. A committed
fulfillment whose reply is lost can be missed. The count resets when the
process restarts.

The Kingdom also runs a synthetic end-to-end health prober
(`MeasurementSystemProber`) that periodically creates and watches a probe
measurement; its metrics are a good first check for "is the whole pipeline
healthy right now, independent of my report?". Reporting emits
`reporting.unreachable_basic_reports` for BasicReports it cannot advance.

Traces (when exported) let you follow synchronous calls without correlating
timestamps across log streams by hand. The RequisitionFetcher-to-TEE WorkItem
boundary in direct-dispatch deployments carries W3C trace context explicitly.
Other durable boundaries may begin a new trace, so `xmm.basic_report.name` is
the cross-trace join key. The results-fulfiller puts the BasicReport, Report,
requisition, group, lifecycle
stage, and final outcome on span labels that the Cloud Trace v1 read API exposes.
More detailed events remain visible only in telemetry backends that retain the
full OpenTelemetry span model, so the CLI also collects structured logs. The
Herald and mill spans carry the BasicReport, Report, Metric, and computation
names. Metrics only show aggregate success-versus-failure counts; use spans and
logs for a specific report.

## The playbook

### S1 — Report creation

The public API server handles both `createReport` (advanced API) and
`createBasicReport` (simplified API). Creation-time failures surface here as gRPC
errors to the caller and as log lines on
`reporting-v2alpha-public-api-server-container`.

Common failures:

- `INVALID_ARGUMENT` — bad input: unset report, invalid report ID, no reporting
  metric entries, invalid `MetricCalculationSpec` name. For a BasicReport, a bad
  CEL expression in an impression-qualification filter is rejected here
  **before** anything is persisted (deliberate — it prevents orphaned rows that
  would later fail EDP fulfillment).
- `FAILED_PRECONDITION` — "measurement consumer not found", or (BasicReport)
  campaign-group invalid.
- `ALREADY_EXISTS` — a report with that ID already exists.
- `NOT_FOUND` — a referenced `ReportingSet`, `MetricCalculationSpec`, or
  `ReportSchedule` does not exist (disambiguated by the message text).
- Permission errors — the `authorization.check` call to the Access service
  denied `reporting.reports.create` (or `CREATE_WITH_DEV_MODEL_LINE` when a
  metric uses a dev model line). Check `access-public-api-server-container`.

If creation returned success, the report row exists; move to S2.

### S2 — Metrics → Kingdom measurements

When a metric enters the `RUNNING` state, the reporting service's measurement
supplier builds signed `CreateMeasurement` requests and calls the Kingdom public
API to create the underlying measurements, then records the returned CMMS
measurement IDs. This runs on the same public API server.

If the report is stuck with no Kingdom measurements:

- Look on `reporting-v2alpha-public-api-server-container` for measurement-creation
  errors. Model-line resolution calls the Kingdom (`getModelLine`); a
  `ModelLineNotFoundException` surfaces as `FAILED_PRECONDITION`, other model-line
  errors as `INTERNAL`. A missing per-MC config surfaces as `INTERNAL`
  ("Config not found for <mc>").
- Confirm whether the Kingdom measurements exist by checking the Postgres
  `Measurements` rows for the metric (`reporting-v2` DB, joined via
  `MetricMeasurements`): a row with a blank `CmmsMeasurementId` means the Kingdom
  measurement was never created (the break is here, S2); a populated
  `CmmsMeasurementId` means it was, so carry that value into the Kingdom trace
  (S3). See [The two reporting stores](#the-two-reporting-stores-and-how-to-hop-between-them).

**Result sync is lazy.** There is no background job polling the Kingdom for
results; the reporting service syncs measurement results **when a client reads**
the metric/report. So a report can be fully computed in the Kingdom yet still
show pending until it is read. If numbers seem stale, read the report again and
watch the public API server logs for the sync path. A metric SUCCEEDS only when
all its measurements are SUCCEEDED; if a metric is FAILED, look for
`buildMetricResult exception` (SEVERE) — a variance/result computation problem
marks the metric FAILED with reason `MEASUREMENT_RESULT_INVALID`.

### S3 — Measurement → requisitions and params (Kingdom)

Trace the **specific** measurement you carried down from S2, not the newest rows.
The `CmmsMeasurementId` stored on the Postgres `Measurements` row is the Kingdom
measurement's resource ID; its measurement segment decodes to the numeric
`ExternalMeasurementId` (URL-safe base64 of the 8-byte big-endian int64 — the same
decode trick used for model-line IDs under
[Model-line mismatch](#model-line-mismatch)). Use that to query the one
measurement:

```bash
gcloud spanner databases execute-sql kingdom \
  --instance=<SPANNER_INSTANCE> --project=<ENV> \
  --sql="SELECT ExternalMeasurementId, State, CreateTime, UpdateTime
         FROM Measurements WHERE ExternalMeasurementId = <EXT_MEASUREMENT_ID>"
```

(If you don't yet have the ID — e.g. you're looking at recent activity rather than
tracing a known report — `ORDER BY CreateTime DESC LIMIT 20` will show recent
measurements, but pin down a single `ExternalMeasurementId` before going further.)

Then its requisitions and computation participants:

```bash
gcloud spanner databases execute-sql kingdom \
  --instance=<SPANNER_INSTANCE> --project=<ENV> \
  --sql="SELECT r.ExternalRequisitionId, r.State, d.ExternalDataProviderId, r.FulfillingDuchyId
         FROM Requisitions r
         JOIN Measurements m USING (MeasurementConsumerId, MeasurementId)
         JOIN DataProviders d USING (DataProviderId)
         WHERE m.ExternalMeasurementId = <EXT_MEASUREMENT_ID>"

gcloud spanner databases execute-sql kingdom \
  --instance=<SPANNER_INSTANCE> --project=<ENV> \
  --sql="SELECT cp.DuchyId, cp.State, cp.UpdateTime
         FROM ComputationParticipants cp
         JOIN Measurements m USING (MeasurementConsumerId, MeasurementId)
         WHERE m.ExternalMeasurementId = <EXT_MEASUREMENT_ID>"
```

Interpret the measurement state:

- **`PENDING_REQUISITION_PARAMS` (1), not advancing** — for a computed-protocol measurement,
  the Duchies have not all set their participant requisition params, so the
  requisitions are still `PENDING_PARAMS` and **not yet visible to any EDP**. This
  is the classic "a Duchy is down" symptom. Find the blocking Duchy: any
  `ComputationParticipants` row in state `CREATED (1)` while its siblings are
  `REQUISITION_PARAMS_SET (2)` is the one that never called
  `setParticipantRequisitionParams`. Confirm on the Kingdom
  `system-api-server-container` that no `setParticipantRequisitionParams` call
  arrived for that computation from that Duchy, and check that Duchy's
  `<duchy>-herald-daemon-container` (the herald is what drives the Duchy's side of
  participant setup). The transition to `PENDING_REQUISITION_FULFILLMENT` (and the
  flip of requisitions to `UNFULFILLED`) only fires when the **last** Duchy sets
  its params.
- **`PENDING_REQUISITION_FULFILLMENT` (2)** — requisitions are `UNFULFILLED` and
  available to EDPs. Go to S4 for each unfulfilled requisition.
- **`PENDING_PARTICIPANT_CONFIRMATION` (3) / `PENDING_COMPUTATION` (4)** — all
  requisitions fulfilled; the Duchies are confirming/computing. Go to S5.
- **`FAILED` (6)** — check `MeasurementDetails` for the failure, and if it's a
  computed-protocol measurement, the Duchy logs (S5). A `ComputationParticipant` in state
  `FAILED (4)` fails the whole measurement.

Per requisition: `UNFULFILLED` → that EDP hasn't fulfilled yet (S4);
`FULFILLED` → done; `REFUSED` → the EDP refused (reason in `RequisitionDetails`).

### S4 — Fulfillment (per EDP)

Determine, from the EDP's onboarding config, whether the unfulfilled
requisition's EDP is on the EDP Aggregator or is a direct EDP.

#### S4-A — EDP Aggregator path

Pipeline: requisition-fetcher → results-fulfiller. Backing metadata
lives in the `edp-aggregator` Spanner database, fronted by two service layers:

- **Internal** (`edp-aggregator-internal-api-server`, Spanner-backed, cluster-only)
  — where requisition-metadata and impression-metadata rows physically live.
- **External v1alpha** (`edp-aggregator-system-api-server`) — the public wrapper
  the fetcher and data-availability-sync call, which delegates to the internal
  service.

Precondition: the EDP's impression data for the dates the requisition spans must
already be registered (the `data-availability-sync` Cloud Function turns `done`
blobs into `ImpressionMetadata` rows). If fulfillment fails with a missing-blob or
no-data error at step 4, that registration — not the fetch — is the real gap (see
[Missing impression blobs](#missing-impression-blobs)).

**Don't skip the impression-metadata service itself.** Both the internal
(`edp-aggregator-internal-api-server`) and public
(`edp-aggregator-system-api-server`) API servers are ordinary services that can be
unhealthy for reasons unrelated to your requisition — out-of-memory, crash-looping,
or misconfiguration — and when they are, registration and lookups silently stall
even though the fetcher and Spanner are fine. Check them
directly:

- **Pod health** (OOMKilled, restarts, crash-loop):

  ```bash
  kubectl get pods -l app.kubernetes.io/component=edp-aggregator-internal-api-server
  kubectl describe pod <pod>   # look for Last State: Terminated, Reason: OOMKilled
  ```

- **Server logs** — errors on either layer (v1alpha wrapper vs Spanner-backed
  internal):

  ```bash
  gcloud logging read \
    'resource.type="k8s_container"
     AND resource.labels.cluster_name="<CLUSTER>"
     AND resource.labels.container_name="edp-aggregator-internal-api-server-container"
     AND severity>=WARNING AND timestamp>="<START>"' \
    --project=<ENV> --limit=40 --format='value(timestamp,severity,textPayload,jsonPayload.message)'
  ```
  Swap `container_name` to `edp-aggregator-system-api-server-container` for the
  public wrapper. `OutOfMemoryError` / `OOMKilled`, container restarts, or
  `UNAVAILABLE`/`DEADLINE_EXCEEDED` here explain "the fetcher stored nothing" or
  "data-availability-sync errored" upstream — the metadata service was the actual
  bottleneck.

- **Is the metadata actually there?** Query the internal store directly (the rows
  physically live in the `edp-aggregator` Spanner DB):

  ```bash
  gcloud spanner databases execute-sql edp-aggregator \
    --instance=<SPANNER_INSTANCE> --project=<ENV> \
    --sql="SELECT ImpressionMetadataResourceId, CmmsModelLine, EventGroupReferenceId,
                  IntervalStartTime, BlobUri, State
           FROM ImpressionMetadata
           WHERE DataProviderResourceId = '<edp-resource-id>'
           ORDER BY IntervalStartTime"
  ```

  Or exercise the **public v1alpha** service end-to-end (confirms the wrapper +
  internal + Spanner path all serve), with the EDP-aggregator mTLS credentials:

  ```bash
  grpcurl \
    -cert edp_aggregator_tls.pem -key edp_aggregator_tls.key \
    -cacert edp_aggregator_root.pem -authority <metadata-storage-api-host> \
    -d '{"parent": "dataProviders/<EDP_ID>"}' \
    <metadata-storage-public-api-target> \
    wfa.measurement.edpaggregator.v1alpha.ImpressionMetadataService/ListImpressionMetadata
  ```

  A clean list means the service is healthy; an RPC error localizes the break to
  the metadata service (public wrapper vs internal/Spanner) rather than the
  fulfillment pipeline.

Trace:

1. **EDPA RequisitionMetadata:** look up *your* requisition by its resource name
   (the `CmmsRequisition` from S2), not by recency — in prod this table has
   thousands of rows:

   ```bash
   gcloud spanner databases execute-sql edp-aggregator \
     --instance=<SPANNER_INSTANCE> --project=<ENV> \
     --sql="SELECT CmmsRequisition, State, GroupId, BlobUri, WorkItem, CreateTime, UpdateTime
            FROM RequisitionMetadata
            WHERE CmmsRequisition = 'dataProviders/<EDP_ID>/requisitions/<REQ_ID>'"
   ```

   (Only when eyeballing a fresh, low-volume run does
   `ORDER BY CreateTime DESC LIMIT 10` make sense.)

   - Row `FULFILLED (4)` but Kingdom still `UNFULFILLED` → the fulfillment RPC to
     the Kingdom/Duchy failed; check the results-fulfiller logs (step 4).
   - Row `QUEUED (2)` → the direct-dispatch path assigned its deterministic
     WorkItem; continue to step 3 using the `WorkItem` value.
   - Row `PROCESSING (3)` while the associated WorkItem is `FAILED (4)` → a
     ResultsFulfiller attempt failed after claiming the metadata. Inspect the
     ResultsFulfiller failure or dead-letter message, remediate it, and then have an
     operator call `RetryWorkItem`. RequisitionFetcher does not restart a dead-letter cycle.
   - Row `STORED (1)` → the blob is registered but direct dispatch has not
     completed its queue transition; check the fetcher.
   - No row → the fetcher never stored it; go to step 2.

2. **requisition-fetcher** (Cloud Function). It polls the Kingdom and is also
   HTTP-triggered, writing every new grouped-requisitions blob to the configured direct-dispatch
   prefix and registering it via the **v1alpha RequisitionMetadata service**. After every row in the
   group is `QUEUED`, the fetcher creates the deterministic ResultsFulfiller WorkItem directly.

   ```bash
   gcloud logging read \
     'resource.type="cloud_run_revision" AND resource.labels.service_name="requisition-fetcher" AND timestamp>="<START>"' \
     --project=<ENV> --limit=30 --format=json | python3 -c '
   import json, sys
   for l in reversed(json.load(sys.stdin)):
       m = l.get("jsonPayload", {}).get("message", "") or l.get("textPayload", "")
       if m and "otel" not in m.lower():
           print(l["timestamp"][:19], m[:200])'
   ```

   - `Created WorkItem results-fulfiller-<groupId> ...` → stored and dispatched;
     continue to step 3.
   - `Wrote grouped requisitions blob ... groupId=<X>` without a WorkItem log →
     inspect the group's metadata rows and the subsequent control-plane error.
   - `Fetched N requisitions` but no "Wrote grouped" → already-stored/deduped; a
     new measurement should produce a fresh write.
   - `SEVERE: Failed to process report <reportId> for <dp>` → a fetch/registration
     error. If it's a metadata write/validation error, also check
     `edp-aggregator-system-api-server-container` (v1alpha wrapper) and
     `edp-aggregator-internal-api-server-container` (Spanner writes).
   - `httpRequest.status` 504 → fetcher timed out (often too many stale
     requisitions in `<edp>/requisitions/`). 401/403 → stale auth token (see
     [Capacity exhaustion masquerading as auth failures](#capacity-exhaustion-masquerading-as-auth-failures)).

   Metric cross-check (Cloud Monitoring): `edpa.requisition_fetcher.storage_writes`
   should climb when new requisitions are stored; a rising
   `edpa.requisition_fetcher.report_failures` or
   `edpa.requisition_fetcher.storage_fails` means the fetcher is erroring rather
   than idle, and `edpa.requisition_fetcher.report_refusals` means it is refusing
   reports it cannot satisfy.

3. **WorkItem dispatch.** In the current path RequisitionFetcher writes the blob
   under its dedicated direct-dispatch prefix, atomically registers every metadata
   row in the group as `QUEUED`, and calls `EnsureWorkItem`. Query the same row's
   `WorkItem` column and match it to `Ensured WorkItem ...` in the
   requisition-fetcher logs. The Secure Computation control plane atomically
   creates a new WorkItem and pending publication, then retries Pub/Sub delivery in
   the background. `EnsureWorkItem` returns an existing matching `QUEUED` or
   `RUNNING` WorkItem without publishing it again. A WorkItem originally created by
   `EnsureWorkItem` therefore self-heals after a transient publish failure because
   its pending outbox row remains durable. Follow the
   [durable WorkItem publication rollout](deployment-guide.md#rolling-out-durable-workitem-publication)
   before enabling direct dispatch. When a deterministic WorkItem is `FAILED` while associated
   metadata remains `QUEUED` or `PROCESSING`, RequisitionFetcher reports the inconsistency but does
   not retry it. After remediation, an operator can call `RetryWorkItem`; the control plane
   atomically returns the WorkItem to `QUEUED`, recreates its outbox row, and republishes it. During
   the controlled upgrade, a new lease-capable worker that receives a redelivery for an unleased
   active attempt atomically replaces that attempt without changing the WorkItem generation. Leased
   attempts recover automatically after lease expiry. `RetryWorkItem` still rejects a `RUNNING`
   WorkItem while an active leased attempt remains. A `SUCCEEDED` WorkItem paired with unfinished
   metadata is inconsistent and still requires investigation.

   Keep the configured direct-dispatch prefix unchanged while any direct group remains `STORED`,
   `QUEUED`, or `PROCESSING`. Recovery compares the persisted `blob_uri` with the URI derived from
   the current prefix; changing it earlier makes those groups unrecognizable to RequisitionFetcher.

4. **results-fulfiller** (GCE MIG). Use trace labels together with logs (see
   [Debugging in production](#debugging-in-production-many-requisitions-in-flight)).
   To isolate your requisition at volume, filter Cloud Trace by
   `xmm.requisition.name` (or `xmm.edpa.group_id` / `xmm.report.name`). Use the
   `xmm.outcome` label for the handled outcome. Cloud Trace v1 does not return
   OpenTelemetry event payloads or span status through its read API.
   Worker redeliveries are not automatically failures: `in_progress` means the
   same WorkItem generation already has an active attempt, `already_completed`
   means it already succeeded, and `stale_delivery` means a newer generation
   superseded the queue message.

   The logs are sparser. A broad severity/stack-trace scan still surfaces the
   exception (the content is in `textPayload`):

   ```bash
   gcloud logging read \
     'logName="projects/<ENV>/logs/edpa.results_fulfiller" AND severity>=WARNING AND timestamp>="<START>"' \
     --project=<ENV> --limit=40 --format="value(timestamp,severity,textPayload)" \
     | grep -iE 'fulfill|process|error|SEVERE|reach|model|WorkItem'
   ```

   In prod, narrow that to a tight `timestamp` window around when your requisition
   was processed (from the trace or the RequisitionMetadata `UpdateTime`), or grep
   for its **WorkItem name** (the TEE runtime logs `Processing WorkItem: <name>`) —
   the raw log lines usually do not carry the requisition name themselves.

   ```bash
   gcloud compute instance-groups managed list --project=<ENV> --regions=us-central1 \
     --format="table(name,targetSize,status.isStable)" | grep results-fulfiller

   gcloud pubsub subscriptions pull results-fulfiller-queue-dlq-sub --project=<ENV> \
     --limit=50 --format="value(message.publishTime,message.data,message.attributes.CloudPubSubDeadLetterSourceDeliveryCount)"
   ```

   Interpretations map to [common failure modes](#common-edp-aggregator-failure-modes):
   `NoSuchElementException ... is missing in the map` → model-line mismatch;
   `ImpressionReadException ... BLOB_NOT_FOUND` → missing impression blob;
   `Unsupported key URI` → KMS-type mismatch; fulfillment logged but Kingdom still
   UNFULFILLED → the `FulfillRequisition` RPC to the Duchy/Kingdom failed (error
   follows). In prod the MIG is essentially never at 0 and the queue always has
   messages, so judge scaling by whether the **undelivered-message backlog is
   growing** against the MIG size, not by "is it zero" (see
   [MIG not scaling to demand](#mig-not-scaling-to-demand)).

   **On the results-fulfiller dead-letter queue** (`results-fulfiller-queue-dlq-sub`),
   WorkItems whose delivery exhausted `max_delivery_attempts` (5 by default) are
   retained for investigation. The
   workload-agnostic DLQ listener terminalizes the WorkItem but does not update
   Requisition Metadata. The `CloudPubSubDeadLetterSourceDeliveryCount` attribute
   shows the attempt count. Match a DLQ message to your requisition by its WorkItem
   payload (it carries the requisitions blob path / groupId). If your requisition is in the
   DLQ, the fulfiller logs from those attempt windows hold the actual error
   (model-line, blob, or KMS above); the DLQ tells you it is terminally stuck, the
   logs tell you why. A metric cross-check:
   `edpa.results_fulfiller.requisitions_processed` climbs with `status=success`,
   and failures appear as `requisitions_processed{status=failure}`. To see the
   failing fulfiller type / model line, open the `requisition_processing_failed`
   span event in Cloud Trace — those breakdowns are span attributes, not metric
   dimensions. After fixing the cause, call `RetryWorkItem` for the existing deterministic
   WorkItem; do not create a replacement WorkItem with a different ID.

#### S4-B — Direct EDP path

A direct EDP runs its own data-provider server, polls the Kingdom public API for
its requisitions, and fulfills them itself:

- **Direct protocol:** calls `FulfillDirectRequisition` on the Kingdom public
  v2alpha `Requisitions` API. The receiving surface is the Kingdom
  `v2alpha-public-api-server-container`.
- **Computed protocol (LLv2 / HMSS / TrusTEE):** streams `FulfillRequisition` to a
  Duchy's requisition-fulfillment endpoint —
  `<duchy>-requisition-fulfillment-server-container` (the same endpoint the EDPA
  results-fulfiller uses). For TrusTEE this is the single aggregator Duchy.

The EDP's own server logs are the primary source (they are outside the CMMS
deployment). On the CMMS side, look at the Kingdom public API container (direct)
or the duchy requisition-fulfillment-server container (computed protocols) for the received call
and any rejection.

### S5 — Computation (Duchies; computed protocols only)

Reached when all requisitions are `FULFILLED` but the measurement is not yet
`SUCCEEDED` (states 3–4). Direct measurements skip this — their result is
available at fulfillment.

Flow depends on the protocol:

- **Liquid Legions v2 (`llv2-mill`, incl. reach-only) and Honest Majority Share
  Shuffle (`hmss-mill`)** are multi-round MPC. The **herald** on each Duchy
  watches the Kingdom, creates the local computation, and confirms participation;
  the **mill job scheduler** spawns **mill** Jobs that run the crypto; mills
  exchange intermediate data through the **computation-control** servers; the
  **aggregator** Duchy performs the final aggregation and reports the result to the
  Kingdom, which sets the measurement `SUCCEEDED`.
- **TrusTEE** is *not* multi-round MPC. There is a single **aggregator** Duchy
  whose mill runs inside a **Confidential Space TEE** (a GCE Managed Instance
  Group), not a GKE mill Job. The EDPA results-fulfiller ships the (optionally
  encrypted) frequency vector to that aggregator Duchy via `FulfillRequisition`
  (same RPC shape as HMSS — see S4), and the Duchy's TrusTee mill decrypts it in
  the TEE and computes the result in one pass. Note the two TEEs in this path: the
  EDPA results-fulfiller TEE (encrypts and ships) and the Duchy TrusTee mill TEE
  (decrypts and computes) — the result computation is on the Duchy side.
  **The duchy GKE `mill-job-scheduler` deliberately does not run TrusTEE**
  (`SUPPORTED_COMPUTATION_TYPES` is LLv2 / reach-only LLv2 / HMSS only; the
  scheduler `error`s on TrusTEE), because the TrusTee mill is a confidential-space
  MIG rather than a K8s Job. So for TrusTEE, do not look for a `trustee-mill`
  container on the duchy cluster — inspect the TrusTee mill MIG instances instead
  (see below).

Detecting a stalled computation:

- **Kingdom-side:** measurement stuck in `PENDING_COMPUTATION` with all
  requisitions `FULFILLED`.
- **Duchy-side (LLv2 / HMSS):** on the relevant duchy cluster (`worker1` /
  `worker2` / `aggregator`):
  - `<duchy>-herald-daemon-container` — `Non-transient error` (SEVERE),
    `Unexpected global computation state`, retry warnings.
  - `<duchy>-llv2-mill-container` / `<duchy>-hmss-mill-container` — mill work; a
    stage crash logs SEVERE from `failComputation`; after too many attempts,
    `Failing computation due to too many failed ComputationStageAttempts`.
    `Computations server not ready` means the internal API wasn't reachable.
  - `<duchy>-computation-control-server-container` — inter-duchy comms; gRPC
    errors reaching a peer duchy indicate that peer is down or unreachable, and
    the computation stalls with no progress.
  - `<duchy>-internal-api-server-container` — the duchy computations DB; the
    computation stage not advancing (or growing `ComputationStageAttempts`)
    indicates a stuck computation.
- **Duchy-side (TrusTEE):** the herald still creates and drives the computation
  (`<aggregator>-herald-daemon-container`), but the crypto runs on the TrusTee mill
  **MIG** (Confidential Space VMs), so its logs are `gce_instance`, not a mill
  container. Typical failures are attestation / KMS decryption in the TEE — see
  [TrusTEE-specific failures](#trustee-specific-failures) below.

A duchy down mid-computation shows up as peer duchies' mills logging transient
gRPC failures to the dead duchy's computation-control target, with the stage not
advancing. (LLv2/HMSS only; TrusTEE has a single aggregator, no inter-duchy round
exchange.)

#### TrusTEE-specific failures

TrusTEE adds a Confidential-Space attestation + KMS step that LLv2/HMSS do not
have, so it has failure modes those protocols never hit. If a TrusTEE measurement
is stuck in `PENDING_COMPUTATION`, check the TrusTee mill MIG instance logs
(`gce_instance`) for:

- `Failed to create KMS client` — attestation / Workload Identity Federation /
  service-account impersonation failure (the TEE couldn't obtain KMS credentials).
  Causes: a misconfigured WIF provider, an unsigned or signature-mismatched mill
  image, `debug_mode` disallowed in the attestation condition, or the wrong
  impersonated service account.
- `Failed to decrypt DEK keyset ...` / `Failed to decrypt requisition data ...` —
  inspect the underlying cause: the KEK URI may be wrong, the decrypter service
  account may lack `cloudkms.cryptoKeyDecrypter`, or the ciphertext may be invalid.
- Wrapped KMS HTTP **429/502/503/504** errors during client initialization or DEK
  decryption trigger the mill's bounded computation-stage retries with backoff.
  HTTP **500** is excluded because a generic server error does not establish a
  temporary failure. Other rejected requests and cryptographic errors without a
  retryable HTTP cause remain permanent failures. EDPA uses the same KMS HTTP
  policy for DEK unwrapping, retrying only before emitting the first event batch
  to prevent double-counting.
- On the EDPA side (results-fulfiller, before it even ships), a TrusTEE requisition
  needs the re-encryption key mapping: `TrusTeeParams.kek_uri_to_key_name` in
  `ResultsFulfillerParams` (the `edp7-trustee-reencryption-key` mechanism) and a
  non-null `TrusTeeConfig`. Missing/invalid entries surface at fulfillment as
  `TrusTee protocol selected but trusTeeConfig is null ...` or an
  `Invalid key name format in kekUriToKeyNameMap ...` from the fulfiller — these are
  TrusTEE-only and would not affect an HMSS/LLv2 requisition for the same EDP.

### S6 — Results sync and post-processing (Reporting)

Once the Kingdom measurements SUCCEED:

- **Metric/report results** are synced lazily when the report is read (S2). If a
  Report is not showing results, read it and watch
  `reporting-v2alpha-public-api-server-container`.
- **BasicReport post-processing.** After a BasicReport's associated Report
  SUCCEEDS, the init container `basic-reports-reports` (of the
  `report-result-post-processor` cronjob) advances the BasicReport
  `REPORT_CREATED (2)` → `UNPROCESSED_RESULTS_READY (3)`. The main
  `report-result-post-processor` container (a Python cronjob, runs every 5 min)
  then reads reports in `UNPROCESSED_RESULTS_READY`, runs the noise-correction /
  consistency solver, writes corrected values, and advances the BasicReport to
  `SUCCEEDED (4)`.

  Categorical failure diagnostics, including solver status and issue enums, are
  logged even when measurement-value logging is disabled. For solver residuals,
  numerical constraint mismatches, report-result values after noise but before
  correction, corrected values, and bounded exception tracebacks, enable
  `--log-noise-correction-values` as described in
  [Configure noise-correction diagnostic logging][noise-correction-logging].
  These diagnostics do not add raw pre-noise inputs to application logs. Enable
  them only where log access and retention policies permit the values.

  A noisy reach of zero can still have nonzero uncertainty. The Reporting API
  retains frequency-bin statistics for zero reach when the measurement
  methodology supports variance calculation; zero-valued bins are not
  necessarily exact observations.

  Check `report-result-post-processor-container` (cluster `reporting-v2`). Failure
  modes:

  - **Solver did not converge** → `QP_SOLUTION_NOT_FOUND`. The solver tries the
    primary method then falls back (log line "Switching to OSQP solver as HIGHS
    solver failed to converge."). A `PARTIAL_SOLUTION_FOUND_*` means a residual
    above tolerance.
  - **Crash / data parse error** → `INTERNAL_ERROR`; the job logs "Failed to
    process BasicReport <name> for MeasurementConsumer <mc>" and marks the
    BasicReport `FAILED`.
  - **State precondition** → a `FAILED_PRECONDITION` writing processed results is
    disambiguated by an `ErrorInfo` reason `BASIC_REPORT_STATE_INVALID`. If the
    report already advanced (`SUCCEEDED`/`FAILED`) it is skipped; if it did not
    advance (a real integrity error, e.g. a missing `ReportingSetResult` or
    `ReportingWindowResult`) it is marked `FAILED`.
  - **Transient** (`UNAVAILABLE`/`DEADLINE_EXCEEDED`) → left in
    `UNPROCESSED_RESULTS_READY` and retried on the next tick.
  - **Non-fatal quality issues** are logged (e.g. large corrections, independence
    or zero-variance consistency checks) without necessarily failing the report.

  If a BasicReport is stuck in `UNPROCESSED_RESULTS_READY`, the cronjob is either
  not running, erroring every tick (check its logs), or hitting a transient it
  keeps retrying.

[noise-correction-logging]:
  <../gke/reporting-v2-server-deployment.md#configure-noise-correction-diagnostic-logging>

## Common EDP Aggregator failure modes

These apply to the S4-A fulfillment path.

### Event-group identifier-format mismatch

When impression history spans legacy event-group reference IDs and newer entity
keys, ResultsFulfiller bridges the formats only when
`ResultsFulfillerParams.event_group_reference_id_entity_key_mapping` is present.
Check its entity type and both prefixes against the identifiers in the
requisition, `ImpressionMetadata`, and `BlobDetails`. The prefixes are
independent, and either may be blank. With the mapping absent, the two formats
remain distinct.

EventGroupSync has a separate config representation of the same mapping. When
enabled, input for the mapped entity type must supply both the legacy reference
ID and its equivalent entity key. EventGroupSync skips an input instead of
creating or updating a resource when either identifier is missing, the mapped
entity ID has the wrong prefix, conversion produces a blank reference ID, or
the identifiers are not exactly equivalent. Inspect
`edpa.event_group.invalid_event_group_failure` by `failure_reason`:

* `entity_id_prefix_mismatch`
* `reference_id_missing`
* `mapped_reference_id_blank`
* `reference_id_mismatch`
* `validation_failure`

These validation skips do not necessarily increment
`edpa.event_group.sync_failure`, so check the invalid-input metric and the
EventGroupSync logs directly.

During a batched EventGroup migration, a requisition may select both
reference-ID-only and entity-key EventGroups if the RequisitionFetcher's
`work_item_dispatch.results_fulfiller_params` contains
`event_group_reference_id_entity_key_mapping`. Without it, mixed selectors are
refused as `UNFULFILLABLE`. Every selected EventGroup must still have a nonblank
entity ID or reference ID. Before enabling EventGroupSync mapping, deploy a
RequisitionFetcher that supports mixed selectors and the identical mapping in
its dispatched ResultsFulfiller params.

For blobs whose impression records lack entity keys,
`ResultsFulfillerParams.whole_blob_entity_types` may identify an exhaustive
entity-key group in `BlobDetails` as covering the whole blob. Configure a type
only when its sidecar group lists every ID at that level: a non-exhaustive type
can silently accept unmatched impressions and overcount.

### Model-line mismatch

A measurement fulfills only when its model line lines up across the places that
reference one; the simplest correct configuration is that the measurement's model
line and the results-fulfiller's model line are the **same** line, and the
impression data was generated under that line.

1. The model line the **measurement** is created with (becomes the requisition's
   model line; must have a **ModelRollout**).
2. The **results-fulfiller's** configured model line(s) (its `--model-line` args),
   which are the keys of its model-line info map; the impression data must be
   generated under the line used for lookup.
3. An optional `model_line_map` entry mapping a requisition model line to the
   model line used for impression lookup.

The fulfiller does `modelLineInfoMap.getValue(requisition.modelLine)`. The map is
keyed by the model line(s) the results-fulfiller is configured with (#2); the value
carries the descriptors, VID index, and an optional `localAlias`. If the
requisition's model line (#1) is not one of those keys, you get
`NoSuchElementException: ... is missing in the map` and every requisition
dead-letters.

**What `model_line_map` does — and its one limitation.** The `model_line_map`
entry maps a requisition model line to the model line used for impression lookup:
for a map key equal to the entry's key, it sets that entry's `localAlias`, and the
fulfiller then reads impressions under the alias instead of the key. That is
genuinely a requisition-line → impression-line mapping. The limitation is that it
operates on **existing** map entries (it is applied with `mapValues`), so it can
only remap the impression line for a requisition line that is *already* a configured
key. It cannot introduce a key that isn't there — so if the requisition's line
isn't among the configured lines at all, the `getValue` above still throws before
the alias is consulted. The fix for that split is to configure the requisition's
model line as a key (i.e. make #1 a configured line), optionally with a
`model_line_map` entry pointing it at the impression line; simplest of all is to
use one model line for #1 and #2 and skip the alias.

Find which model line actually has the impression data:

```bash
gcloud spanner databases execute-sql edp-aggregator \
  --instance=<SPANNER_INSTANCE> --project=<ENV> \
  --sql="SELECT CmmsModelLine, EventGroupReferenceId,
                COUNT(DISTINCT IntervalStartTime) AS dates, COUNT(*) AS num_rows
         FROM ImpressionMetadata WHERE EventGroupReferenceId = '<reference-id>'
         GROUP BY CmmsModelLine, EventGroupReferenceId"
```

Before concluding a line has no ModelRollout, decode its resource ID to the numeric
external ID (URL-safe base64 of the 8-byte big-endian int64) and check the
`ModelRollouts` table. A bare rollout is not always enough: a measurement's model
line needs a rollout whose `ModelRelease` references the `Population` the
measurement uses. Join `ModelRollouts → ModelReleases` and confirm the release's
population matches before assuming the rollout is valid.

### Missing impression blobs

`ImpressionReadException ... BLOB_NOT_FOUND` means an `ImpressionMetadata` row
references a GCS blob that does not exist. Note that `DataAvailabilitySync` checks
the encrypted-impressions blob is present before it registers a row (it logs
`Encrypted impressions blob non found for metadata: ...` and **skips** that
metadata when the blob is absent), so a row for a never-existed blob is not created
through the normal sync path. The realistic cause is a blob that existed at sync
time and was **deleted or archived afterward while its Spanner row stayed live**:

- **Deletion on a versioned bucket.** If the bucket has object versioning enabled,
  a plain delete emits an `OBJECT_ARCHIVE` event, not `OBJECT_DELETE`. The cleanup
  path only fires on delete, so the row is never cleaned and the live object is
  gone → `BLOB_NOT_FOUND`. (Permanently removing all versions produces a real
  `OBJECT_DELETE`.) First confirm versioning is actually on for the bucket —
  `gcloud storage buckets describe gs://<BUCKET> --format='value(versioning.enabled)'`
  (or `gsutil versioning get gs://<BUCKET>`); if it returns `True`, this archive
  behavior applies.
- **Cleanup didn't run or failed.** The intended flow is: GCS `OBJECT_DELETE` →
  `data-watcher-delete` → `DataAvailabilityCleanupFunction`, which soft-deletes the
  Spanner row (after re-checking the object isn't still live). If
  `data-watcher-delete` is unhealthy or the delete event dead-lettered, the row
  survives its blob — check the **`data-watcher-delete-dlq-sub`** DLQ and the
  cleanup function logs.
- **Out-of-band Spanner state** — a row manually written or left pointing at a
  content-hashed blob path that was never (re)produced.

For the model line the requisition resolves to, **every date the requisition spans
must have a metadata row whose blob exists and decrypts.** To repair, either let
cleanup remove the orphaned rows (permanently delete the archived blob versions so
a real `OBJECT_DELETE` fires) or regenerate the data: delete the stale rows first
(the metadata store enforces a unique `BlobUri` index, so re-registering a claimed
URI fails `ALREADY_EXISTS`), re-trigger the sync by rewriting the `done` blob, and
verify decryption afterward.

### KMS-type mismatch

`Unsupported key URI` means the EDP's configured `kms_type` disagrees with how the
data was encrypted (`gcp-kms://` vs `aws-kms://`). Check the KEK URI in a metadata
blob (`gcloud storage cat ... metadata.binpb | strings | grep -i kms`) against the
EDP's config, and regenerate with the matching type. Never hand-edit
`metadata.binpb`; that breaks Tink envelope encryption
(`No matching key found for the ciphertext`).

### MIG not scaling to demand

The results-fulfiller MIG autoscales on the queue's undelivered-message metric. In
a quiet environment the tell is "work dispatched but MIG stays at 0"; in prod the
MIG is essentially never 0, so the real symptom is the **undelivered-message
backlog growing faster than the MIG drains it** — requisitions pile up `STORED`
and fulfillment latency climbs. Inspect the autoscaler and backlog:

```bash
gcloud compute instance-groups managed describe results-fulfiller-mig-v2 \
  --project=<ENV> --region=us-central1 \
  --format="value(targetSize,status.isStable,autoscaler)"
```

If the backlog is rising while the MIG is pinned below `maxNumReplicas`, the
autoscaler or subscription is unhealthy or the cap is too low; if the MIG is at its
max and still behind, it is capacity-bound (see capacity exhaustion below). A MIG
genuinely at 0 with a non-empty queue is only expected in a quiet environment — in
prod it points at a broken autoscaler or subscription.

### Capacity exhaustion masquerading as auth failures

On a shared environment, a common cause of aggregator fulfillment stalling is
**not** IAM — it is Confidential-VM capacity exhaustion
(`ZONE_RESOURCE_POOL_EXHAUSTED`) on the results-fulfiller MIG. While GCE retries for
capacity, the requisition sits unfulfilled and any auth token minted earlier for a
fetcher trigger can expire, so a later fetcher call returns 401 — looking like an
IAM bug but actually a stale token. Confirm before touching IAM:

```bash
gcloud logging read \
  'protoPayload.status.message:"ZONE_RESOURCE_POOL_EXHAUSTED" AND timestamp>="<START>"' \
  --project=<ENV> --limit=10 \
  --format="value(timestamp,protoPayload.resourceName,protoPayload.status.message)"
```

If present, the immediate fix is a re-trigger once capacity is available. (This is a
runtime symptom; longer-term MIG zone/capacity tuning is out of scope for this
guide.)

### Stale requisitions and post-fix retries

In production, concurrent requisitions from many reports are the normal state, not
a hazard to avoid — the pipeline is designed to fulfill them in parallel, so
"another report is running" is never itself the problem. (In a **quiet test**
environment the opposite caution applies: two manually-triggered runs can interfere
because the shared MIG may drain one run's queue and scale down before the other's
late requisitions arrive — but that is a test artifact, not a prod concern.)

What does bite you in prod is **stale requisitions retrying after a config change.**
A requisition created before you fixed a misconfiguration keeps redelivering from
the queue and re-emitting its *old* error, so the same SEVERE line can appear long
after the fix. Before treating a log line or DLQ entry as a live failure, confirm
it belongs to a requisition created **after** your change — check the requisition's
`CreateTime` (Kingdom or EDPA) or the delivery timestamp, and match the
`GroupId` / `CmmsRequisition` to current work rather than assuming the newest error
reflects the current config. Conversely, when a failure mode points at
configuration (model line, KMS type, EDPs config, or RequisitionFetcher WorkItem
dispatch config), suspect a recent config change
as the root cause and compare against the last-known-good value rather than
inventing a new one.

## Anti-patterns

- Reading `PENDING_REQUISITION_PARAMS` as an EDP problem — until the Duchies set
  params, the requisitions are not even visible to EDPs; look at the
  `ComputationParticipants` states and the herald.
- Looking for a direct EDP's requisition in the aggregator pipeline (or vice
  versa) — check which path the EDP uses first.
- Reading `jsonPayload.message` for the results-fulfiller (usually empty) instead
  of `textPayload`, or grepping its logs for a requisition id that isn't there —
  most per-requisition detail is in the trace, not the log.
- Assuming a model line has no rollout without decoding its ID and checking, or
  assuming any rollout is sufficient (it must reference the measurement's
  Population's release).
- Hand-editing `metadata.binpb` to "fix" a blob URI or model line — regenerate
  instead.
