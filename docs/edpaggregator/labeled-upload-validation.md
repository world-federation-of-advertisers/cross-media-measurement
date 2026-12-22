# Direct upload validation

A publisher that uploads already VID-labeled impressions finalizes a model-line
date by writing its `done` object. DataWatcher queues that exact object
generation for validation in an attested TEE. The worker reads all sidecars and
their generation-pinned impression blobs, decrypts them, and validates every
record against the Population Spec and event template version configured for
the model line.

- **Pass:** The worker creates a private verdict with the marker, model
  artifacts, and object generations. It then queues Data Availability Sync.
  Sync uses that same verdict before registering or advertising the revision.
- **Reject:** The worker stores the rejection reason and emits an outcome
  metric. It never queues sync for the rejected revision. Have the publisher
  correct the files and upload `done` again; the entire date is checked against
  the new generation.
- **Retry:** A transient error leaves the attempt retryable. Redelivery of a
  passing revision reuses its verdict and the same sync WorkItem. A superseded
  marker cannot validate a newer revision.

Already-published coverage is retained at cutover. After activation, a new
finalization or a repair that republishes direct-upload coverage requires a
matching verdict. EDPA-managed VID Labeler output keeps its existing route.
Providers outside the pilot retain their existing flow.

Verdicts are immutable per upload generation and trusted model revision. If
the model changes while the same marker is retried, the validator checks the
whole upload under the current revision and records a separate verdict. A
previously completed validator WorkItem will not be dispatched again on its
own; refinalize if an upload still needs validation after the model change.

Existing coverage stays published. Replay and recovery that would write
availability or activity require a pass for the active model revision and the
exact uploaded objects. A missing current pass blocks those writes until
validation runs. The publisher only needs to rewrite shards that do not match
the active model. A private rejection can identify the failed object's key and
generation; logs only carry the hashed object identity.

## Optional VID quality diagnostics

Set `labeled_upload_validator_quality_baseline_uri` to a JSON object in the
environment's config bucket. Use a trusted baseline for each provider and
model revision, keyed by
`<DataProvider resource name>/<ModelLine resource name>/<event-template version>/<population spec generation>/<descriptor generation>`.
The value holds `minVid`, `maxVid`, and `impressions` as decimal strings,
`maxHashBucketShare` as a number, and `rangeShares` as 16 numeric shares summing
to 1. A comparison needs at least 1,000 impressions in both the upload and the
baseline. Its aggregate signals never affect the validation result.

## Deployment checks

Roll out the dev pilot in separate stages. The normal Update CMMS workflow
updates the control plane before its full Terraform apply, so do not deploy the
pilot route as the first release:

1. Deploy the validator infrastructure revision (#5401). Provision its queue,
   dead-letter subscription, and subscriber permissions while the watcher routes
   and listener are unchanged. Verify that the subscription exists.
2. Pause dev edp7 external finalization and its scheduled recovery. Drain its
   old direct sync and recovery work. Deploy the listener and proof policy
   (#5403), which renders the dev recovery job suspended. Verify the hold and
   that no recovery jobs are active before deploying the enforcing sync and
   recovery entry points (#5400). Set `run-tests: false` for the intermediate
   Update CMMS deployments and keep automated dev edp7 finalizers paused. The
   standard cloud test writes dev edp7 `done` markers, so run it after cutover.
   Verify the signed validator is available and retire older sync and recovery
   revisions before resuming intake. Verify that an exhausted delivery reaches
   the dead-letter listener and does not enqueue sync.
3. Deploy the dev edp7 watcher route (#5402). This release removes the
   scheduled recovery hold. Resume external intake after the route is live.
   Refinalize any unpublished upload whose previous event went to the legacy
   route, or whose event was held during the cutover. Run the standard cloud
   test and the cloud correctness profile; record throughput and time to
   availability.

Do not change the other provider routes until the dev pilot passes. A wider
rollout provisions and verifies each provider's proof policy before changing
its watcher route. Managed-only providers need no validation policy.

Confirm that the signed validator can read its provider TLS secrets and
has the expected GCP and AWS attestation grants before accepting external events.
Verify that the scheduled recovery workload identity can read the verdicts and
trusted model artifacts as well as its mounted provider config. For a model line
with a separate external bucket or prefix, route its `done` notifications to
validation and grant the signed worker read access to that configured source.

Before activating a provider's route, check its publisher-approved shard sizes
and encryption formats. The existing JVM writer uses streaming AEAD, which also
supports larger shards. If a publisher uses single-shot AEAD, rewrite shards
above 256 MiB with the streaming writer or split them into smaller shards before
finalizing new uploads. Already-published coverage needs no rewrite.

To roll back, pause external intake first. Resume after the validated route and
proof checks are serving together again.

Only the validation worker should have permission to create verdicts under
`labeled-upload-validation/` in the operator config bucket. Publishers must
have no access to the verdict store. Sync and repair operators read it. Keep
verdicts for the lifetime of the upload and its recovery window. Before
cutover, the EDP must authorize the signed validator image in its key policy,
as it does for the attested ResultsFulfiller. Terraform uses the same model
artifact mapping to generate ResultsFulfiller startup arguments and
`model-bindings.json` for validation, sync, and recovery. Kingdom supplies the
event-template version. When changing model artifacts, publish them under new
object names, pause the affected intake and recovery, and roll out the manifest
and ResultsFulfiller arguments together. Replace running worker replicas and
verify that they use the new release before resuming intake. The hash-only
cloud-test line uses the VID Labeler Population Spec, so its test data is
checked against the same ranges that assigned its VIDs.

Replay and recovery read the active provider configuration from the protected
EDPA config bucket. For a manual run, set `--edpa-config-storage-bucket` or
`EDPA_CONFIG_STORAGE_BUCKET` to that bucket URI. The local provider file
supplies TLS paths; it cannot change enrollment or the source route.

Run the cloud correctness workflow with the `labeled-upload-validation`
profile after deployment. It reads verdicts and uses the `WorkItemsByResourceId`
index in the `secure-computation` database to check that the rejected generation
did not enqueue sync and the corrected generation did. The test identity needs
read access to both. Verify the existing measurement and managed labeling results.

Before broad adoption, use the histogram
`edpa.data_availability.finalized_to_published_ms` to compare p50/p95 across
representative uploads. It records the time from marker creation to a successful
Kingdom availability write, excluding skipped and empty uploads. Review validator
outcome, duration, rows and bytes alongside it, and follow the W3C trace context
from DataWatcher through the validator and sync.

Aggregate VID distribution signals are diagnostic only. An optional trusted
baseline must match the provider, model line, artifact generations, and event
template version. Missing or undersized baseline samples skip comparison.
