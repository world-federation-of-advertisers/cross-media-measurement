# Migrate VID dispatch to WorkItems

Raw-upload notifications use `vid-labeling-dispatch-queue`. The existing dispatcher
Cloud Function accepts Pub/Sub push WorkItems and legacy DataWatcher HTTP requests.
The worker uses the common WorkItemRunner for leased attempts and durable outcomes.
Its 480-second function timeout, one-instance limit, one-request concurrency, and
existing RPC pacing remain unchanged. The queue uses a 600-second acknowledgment
deadline, up to 100 approximate delivery attempts, and 10–600-second backoff.

## Payload and recovery

`WorkItem.WorkItemParams.app_params` contains `VidLabelingDispatchWorkItemParams`.
It carries the provider and optional recovery references. Ordinary dispatch carries
its exact source URI/generation/creation time only in outer
`data_path_params`, enabling standard source admission and indexed lookup.
Recovery instead carries that complete source in `app_params.recovery.source`,
with the source upload and authorizing UploadHealingOperation resource names.
The dispatcher derives authorized ModelLines from that operation's selected
recovery-target steps, then validates checkpoint, source and row authorization.
Recovery leaves outer source unset so approved historical replay is not suppressed.

The stable intake ID includes source identity and dispatch intent. Ordinary intake
and approved correction replay of one generation are distinct jobs. Equivalent
recovery deliveries deduplicate. Downstream upload and child-job request IDs remain
unchanged. A successful dispatch job means registration/dispatch invocation finished;
labeling and availability continue separately. Successful quarantine and legitimate
no-work outcomes complete intake. The existing best-effort fast-path/Monitor backstop
remains unchanged.

For a custom manifest using `#SecureComputation`, enable
`_vidLabelingDispatchQueueEnabled` only when the dispatch queue is provisioned.
The generic definition defaults to disabled; the CMMS manifest enables it alongside
its committed Terraform queue configuration.

## Deploy

Deploy this release as one coordinated breaking change. Choose a window with no
raw `done` notifications in flight and no active UploadHealingOperation; the
deployment does not drain or migrate earlier HTTP deliveries.

Run **Update CMMS** once. It first rolls out the control plane with the
`vid-labeling-dispatch-queue` registry entry while dead-letter processing is
paused. Its first Terraform apply creates the dispatcher, the queue with
authenticated push delivery and a dead-letter queue, and their IAM grants before
it uploads the DataWatcher configuration, then redeploys DataWatcher and the
healing controller. The control plane then resumes dead-letter processing.
Deployments that do not use Update CMMS must apply the same order.

The EDPA cloud test in Update CMMS writes raw `done` markers and waits for VID
labeling to succeed, exercising storage-event intake through the queue.

Push deliveries rejected while new IAM grants propagate are retried by Pub/Sub.

## Rollback

Restore the `http_endpoint_sink` raw-upload routes in the DataWatcher
configuration and apply Terraform; the dispatcher still accepts HTTP requests.
Keep queue resources, the registry entry, queued jobs and compatible worker code.
Never downgrade the worker while queued work remains.

## Failure signals

Dispatch alert policies count terminal worker failures and confirmed exhausted
deliveries from payload-free lifecycle logs. The exhaustion event precedes the
DLQ acknowledgment, so draining the subscription does not erase the signal.
Inspect the event's WorkItem name, execution generation, attempt/error evidence
when present, and stored application source. An upload record may not exist.

TODO(world-federation-of-advertisers/cross-media-measurement#4912): Configure
approved operator notification channels in Dev, Head and QA and verify receipt of
a test notification. Until then, the policies create incidents without notifying
an operator.

## Inspect and retry

Inspect a failed dispatch WorkItem before retrying. Use the existing `VidLabelingHeal`
tool and the same control-plane connection/TLS flags as `retry-failed`. A Picocli
argument file can hold those flags once:

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:VidLabelingHeal -- \
  get-dispatch-work-item workItems/WORK_ITEM_ID @control-plane.flags

bazel run //src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:VidLabelingHeal -- \
  retry-dispatch-work-item workItems/WORK_ITEM_ID \
  --expected-work-item-generation=INSPECTED_GENERATION @control-plane.flags
```

Inspection prints execution generation, state and stored ordinary/recovery source,
including malformed parameters that may explain a failure. Retry requires `FAILED`
and the exact positive execution generation inspected. It refuses `RUNNING`,
unsupported states and generation mismatches before issuing RetryWorkItem. The server
checks that generation transactionally again against concurrent retries. The command
prints the returned generation/state and exits nonzero on RPC failure; it never
automatically resubmits an uncertain retry.

Low-level fallback:

```shell
grpcurl -cert CLIENT_CERT_PEM -key CLIENT_KEY_PEM -cacert TRUSTED_ROOTS_PEM \
  -authority CONTROL_PLANE_CERT_HOST \
  -d '{"name":"workItems/WORK_ITEM_ID"}' CONTROL_PLANE_TARGET \
  wfa.measurement.securecomputation.controlplane.v1alpha.WorkItems/GetWorkItem

grpcurl -cert CLIENT_CERT_PEM -key CLIENT_KEY_PEM -cacert TRUSTED_ROOTS_PEM \
  -authority CONTROL_PLANE_CERT_HOST \
  -d '{"name":"workItems/WORK_ITEM_ID","expectedWorkItemGeneration":"GENERATION"}' \
  CONTROL_PLANE_TARGET \
  wfa.measurement.securecomputation.controlplane.v1alpha.WorkItems/RetryWorkItem
```

Execution generation belongs to the WorkItem; it differs from the GCS object
version in the selected source's `generation`. Retry advances execution generation while
retaining source identity and original parameters. Duplicate source notifications do
not restart terminal jobs. Correct invalid configuration/authorization before retrying;
use a new `done` generation only for an actual revised upload, not to restart a job.

Pub/Sub handles retry timing and exhausted-delivery DLQ forwarding. The Secure
Computation generic listener records terminal WorkItem failure. Attempt history is
for diagnosis; the deprecated queue `max_work_item_attempts` field is not the retry
counter. WorkItems carry metadata references only; keep payload-free trace attributes.
