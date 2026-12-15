# Impression deletion operations

This guide is for market operators who deploy and run impression deletion in
the EDP Aggregator (EDPA). Only an operator using the dedicated deletion
credential can submit a request. Each request removes configured user identifiers from retained raw Parquet
for one Event Data Provider (EDP). Only one deletion per EDP can be active.

1. [Understand what deletion changes](#what-a-deletion-changes).
2. [Deploy the worker, API, and queue](#deploying-the-impression-scrub-worker).
3. [Verify the deployment with synthetic impressions](#verify-deletion-with-synthetic-impressions).
4. [Prepare and submit a deletion](#submit-a-deletion).
5. [Monitor the request and retry failures](#monitor-and-retry-a-deletion).

Use [temporary file cleanup](#when-temporary-file-cleanup-is-blocked) for stuck
cleanup, [planning record retirement](#retiring-a-deletions-planning-records)
after a terminal request, and [worker sizing](#sizing-a-deletion-for-a-48-hour-target)
before running a large deletion.

## What a deletion changes

Submit the **reference buckets** to find in stored raw Parquet. The selected column
identifies matching impressions. On a matching row, the worker makes the affected
Parquet fields nullable as needed and clears every configured labeler user ID and
fingerprint. The impression row, its event data, and existing labeled files are preserved.

Use a UTF-8 string, unsigned 32-bit integer, or 64-bit integer for the selected
Parquet column. Deletion rejects signed 32-bit columns, including when removing
ranks, because that type cannot represent reference buckets up to four billion.

Use `--purge-rank-maps` to also remove saved assignments from model lines that use the
selected Parquet column as their rank key. The worker uses the CSV values directly, including
when a previous request already cleared the raw rows. Submit a separate request for each
column whose rank assignments you want to remove. Complete the
[rank-map rollout steps](#configure-rank-map-cleanup) first.

EDPA uses Metadata Storage registrations to find impression files, including
older generations that are still registered. It also cleans registered rank
maps when requested. Operators handle objects that never registered and
archived copies outside the registrations. Delete those copies separately
within your market's erasure deadline. See [managing GCS archives](#manage-gcs-archives).

Deletion requests do not apply to future uploads. Make sure the upstream
provider has removed the identifiers from its exports, including any later
backfill. See [how to coordinate uploads and replay](#coordinate-deletion-with-uploads-labeling-and-corrections).

## Deploying the impression scrub worker

If the deployment ran a preview worker or you are rolling back Metadata Storage,
follow the [upgrade and rollback steps](#upgrade-or-roll-back-a-deletion-deployment)
before replacing the services or workers.

### Enable the API and authorize operators

The deletion worker is opt-in. Deploy the [base EDPA services](deployment-guide.md#deployment)
first, then enable the deletion API and worker as described here. The operator CLI uses a dedicated
deletion submitter certificate. It can create and track a deletion for a configured
EDP. Store its private key in Secret Manager and grant access only to the approved
operator identity. Use a certificate chain trusted by both the public Metadata
Storage API and the Secure Computation Control Plane. Mount only its public
certificate on the public Metadata Storage server.

The worker keeps the standard EDPA client certificate used by other TEE apps.
It can track and advance an accepted deletion and publish its replacements. Its
trusted configuration and Cloud Storage and KMS permissions govern which EDPs
it can process. EDP client certificates and the shared worker certificate cannot
create deletions.

Before enabling deletion for a provider, apply the Metadata Storage migration
and roll both Metadata Storage servers and the VID Labeling Dispatcher. Grant
the internal Metadata Storage service account `storage.objects.get` only on
that provider's registered raw object prefixes. The server reads the creation
metadata for the specified generation; it does not read the file contents
or need a decryption key. Verify that new uploads have a source creation
time recorded for every file. Registrations with missing, conflicting, or
unverified times can still succeed, but their uploads wait for deletion to
finish before starting new labeling work.

Keep coordinated deletion disabled while provisioning the queue and worker.
When upgrading a preview installation, pause submissions and finish or reconcile
legacy WorkItems, pending publications, and provider fences. The preview worker
uses a different publication operation ID and cannot publish for a coordinated
deletion. The schema and Metadata Storage servers can be installed while
coordination is off.

Once the compatible worker is ready on the queue and the operator has the
matching CLI, set `_impressionDeletionSubmitterCertFile` in the
Metadata Storage deployment overlay to the operator certificate filename in the
configuration ConfigMap. With direct server flags, set
`--enable-impression-deletion-api` on both servers and
`--impression-deletion-submitter-cert-file=FILE` on the public server. Set
`--impression-scrub-publication-client-cert-file=FILE` to the EDPA worker's
public certificate on the public server, and to the public server's relay
certificate on the internal server. The worker uses the public API over the
private network. The public server relays to the internal journal, which verifies
that publication is tied to the same EDP's active deletion.

### Provision the Confidential Space worker and queue

Publish and allowlist the attested `edp-aggregator/impression_scrub` image for the EDPs it will serve.
Provision `impression-deletion-queue`, `impression-deletion-subscription`, and the dead-letter
route as for other EDPA WorkItems. Add this queue to the Control Plane config only when its Pub/Sub route
and worker are ready. The queue accepts
`type.googleapis.com/wfa.measurement.securecomputation.controlplane.v1alpha.WorkItem.WorkItemParams`.

### Manage GCS soft-delete retention

Operators manage soft-deleted copies separately under their market's erasure
policy. EDPA cleans registered data and verifies cleanup of live and
noncurrent staging generations. GCS can retain soft-deleted copies of raw
files, rank maps, request files, and staging objects until their retention
expires.

The Terraform fixture disables soft delete. Use the same setting on a
dedicated staging bucket if the market wants GCS to remove temporary copies
when EDPA deletes them.

```hcl
soft_delete_policy {
  retention_duration_seconds = 0
}
```

For a directly managed bucket, use
`gcloud storage buckets update --clear-soft-delete gs://BUCKET` to disable soft
delete. List copies that GCS retains with
`gcloud storage ls 'gs://BUCKET/**' --soft-deleted`. Copies that already
entered soft delete keep their original expiration date.

### Configure worker storage and KMS

Object Versioning is optional for deletion. Keep every registered generation
readable until it is replaced or removed from Metadata Storage. With versioning
off, overwriting an object can remove a required generation and leave its
deletion request open.
Give the worker permission to use each configured EDP's Cloud KMS key and only the required
impression and staging storage. Use a dedicated private staging prefix for each EDP. The worker
retains temporary replacements needed to recover an interrupted publication, then removes and
verifies the remaining staged generations before reporting success. When a retry takes over the
fence, it can recover the same publication journal; the previous attempt can no longer change
the journal or release the fence. Each attempt has a separate staging path, so delayed cleanup
cannot delete files staged by a newer attempt. Do not use a lifecycle rule
to delete these temporary replacements while they may be needed for recovery. Keep the exact
request CSV under a separate input prefix.

Give operators access to a private staging prefix dedicated to deletion
requests. Do not grant public access or configure upload notifications on this
prefix. Grant operators `storage.objects.create` and `storage.objects.get` on the
private request prefix so the CLI can verify retries against the staged generation.
Use the worker's configured `input-prefix` as the CLI's `--staging-prefix`.
Keep the exact request file generation available while a deletion is active.
A retry cannot use a reuploaded generation. Remove the input only after the
deletion reaches a terminal state and its workers are done. Confirm that bucket
retention and any object holds are compatible with the market's erasure deadlines.

Before changing the staging upload protocol, finish active deletions and stop
the earlier workers. Do not mix worker versions that use different staging
protocols on the same queue. The worker records each upload session separately
in the EDP's private manifest prefix, then checks that it still owns the attempt
before sending any bytes. It also records the confirmation for each upload
separately. A retry prevents the previous attempt from starting more uploads
before checking its unconfirmed sessions. It verifies that each upload completed
or cancels it in Cloud Storage before clearing temporary objects. If an outcome
is unknown, the request stays active. Treat these records as private credentials
until each session has ended; do not share session URLs or expose the manifest
prefix to uploaders.

Run `ImpressionScrub` with the standard EDPA TEE flags, the scrub subscription, the private
`--metadata-storage-public-api-target`, and `--scrub-storage-config=FILE`. The configuration is
a Java properties file supplied by the deployment. For a Confidential Space deployment, point this
flag at a `gs://` object in the trusted configuration bucket, for example:

```properties
providers=example-edp
vid-labeling-config=gs://example-edpa-config/vid-labeling-dispatcher-config.textproto
input-prefix=gs://example-scrub-input/requests
max-files-in-parallel=10
max-finalization-files-in-parallel=8
metadata-inventory-requests-per-second=10
example-edp.private-stage=gs://example-scrub-output/encrypted-staging
example-edp.raw-prefix=gs://example-impressions/raw
example-edp.managed-raw-prefix=gs://example-impressions/managed-raw
example-edp.event-id-columns=event_id
example-edp.rank-prefix=gs://example-impressions/ranks
```

Set `max-files-in-parallel` to cap how many files a worker can scan, rewrite,
or verify at once. The same limit applies to rank key lookups and staging of
live rank-map replacements. The default is 10. Use 1 to process files
serially.

Set `max-finalization-files-in-parallel` to control how many raw replacements
one finalizer can publish concurrently and how many temporary batch files it can
delete concurrently. The default is 8. Use 1 to publish and clean up one file
at a time.

Set `metadata-inventory-requests-per-second` to a positive integer to cap the
Metadata Storage requests that list raw file registrations, including continuation
pages. The default is 10 per second per worker process, shared across providers.
When sizing the deployment, account for the total rate across worker processes.

Set `vid-labeling-config` to the same trusted configuration used by the VID
Labeling Dispatcher. The worker reads it at startup. If the mapping changes,
finish any active deletion requests, restart the worker with the updated mapping,
and then resume submissions. The matching column must feed `user_id` or
`user_id_fingerprint` for the EDP. On each matching row, deletion clears all
columns mapped to these fields across the provider's model lines. This includes
email, phone, logged-in and logged-out IDs, and configured proprietary ID spaces.
If any of these columns also feeds a nonidentity labeler field, an event
template, an entity key, an event ID, or an event ID fingerprint, the request
is rejected. For a matching column annotated as an unsigned integer, use
unsigned decimal values in the CSV.

Use exclusive provider prefixes. Raw file names end in `.parquet`. Configure a
separate `managed-raw-prefix` for the provider and set the same location in
`_scrubManagedRawStoragePrefixes` on the internal Metadata Storage deployment
(or its `--impression-scrub-managed-raw-storage-prefix=PROVIDER=gs://BUCKET/PREFIX`
flag). Apply the raw relocation schema and update both Metadata Storage servers
and the VID Labeling Dispatcher before enabling the worker with this setting. If the deletion lane already runs
an older preview, pause new requests and finish active deletions, including
pending publications. Replace the entire worker pool before resuming. After
relocation, keep workers and Metadata Storage versions that support managed
registrations until no managed registrations remain. Only the deletion worker writes
managed replacements; the labeling workers need read access. Keep the managed
prefix outside any publisher upload folder or watched prefix.

### Manage GCS archives

If your market wants GCS to expire old noncurrent generations automatically,
add a lifecycle rule to the relevant `google_storage_bucket` resource. This
example makes noncurrent versions under `retired-uploads/` eligible for deletion
30 days after supersession or deletion of the live object.

```hcl
lifecycle_rule {
  action {
    type = "Delete"
  }
  condition {
    with_state                 = "ARCHIVED"
    days_since_noncurrent_time = 30
    matches_prefix             = ["retired-uploads/"]
  }
}
```

Choose a retention period that meets your market's erasure deadline, such as 10
or 30 days. Limit the rule to prefixes
where no registration or job can still need an expired generation. A new
upload at the same object name can make a registered generation noncurrent.
Deleting it before EDPA moves the registration would break labeling or replay.
The rule applies to noncurrent GCS versions. A retired rank map or an
older private archive copy can still be a live object at its own name.
Delete those copies separately according to your market's backup and erasure
policy.

GCS runs lifecycle rules asynchronously. The retention window starts when a
version becomes noncurrent. Use a policy or separate cleanup that meets your
user deletion deadline.
See [GCS Object Lifecycle Management](https://cloud.google.com/storage/docs/lifecycle)
and the [Terraform bucket lifecycle reference](https://registry.terraform.io/providers/hashicorp/google/latest/docs/resources/storage_bucket#lifecycle_rule).

### Configure batch limits

The worker uses these defaults. Set the properties in the same trusted
storage config to run with different limits:

```properties
max-files-per-batch=500
max-bytes-per-batch=68719476736
max-concurrent-batches=10
```

The planner reads exact file registrations in bounded pages from Metadata
Storage and uses the registered sizes to form batches. A batch can include
files from different impression dates. During publication, the worker also
checks older files registered after the request was accepted.

The defaults are 500 generations and 64 GiB per batch. A file larger than the
byte limit gets its own batch. By default, a deletion can run up to ten
batches at once, each bounded by `max-files-in-parallel`. Set
`max-concurrent-batches` to change the batch limit. The planner records it when
it seals the plan; sealed plans keep that value.

The renewable attempt lease runs without an overall timeout by default. If the worker sets
`WORK_ITEM_ATTEMPT_MAX_RUNTIME_SECONDS`, choose a value long enough for the
longest batch or the final cutover.

### Configure rank-map cleanup

Configure `rank-prefix`
only for providers that support `--purge-rank-maps`, and include all registered rank maps in that
prefix. If the provider registers bucket-relative rank map paths, configure the same trusted
prefix on the internal Metadata Storage server using
`--impression-scrub-rank-storage-prefix=example-edp=gs://example-impressions/ranks`.
This is a server setting; a request cannot choose the bucket for a relative registration.
List raw event ID columns in `event-id-columns` to protect impression identity.

Deploy pool assignment, VID labeling, and deletion with the shared user ID mapping before
building retained rank maps. All three use the single scalar Parquet column mapped to the model
line's configured `profile_info.<UserInfo>.user_id`. Select the same Parquet column in the deletion
request. Use exact string IDs and decimal integer IDs without leading zeros or a plus sign.
For example, submit `123` for the integer 123. For a string column, `0123` is a distinct ID.
Rebuild or retire any pre-release maps keyed by event ID before enabling the flag.

Keep the user ID mapping fixed for each provider and model line while its
rank maps are registered for labeling. The rank cleanup worker validates those
mappings when it reads the current rank map registrations.

When a registered rank map changes, the worker writes it at a new object name. Metadata Storage
then switches the registration in one transaction and retains the snapshot's original computation
time. The operator handles the retired map under the market's archive policy.
Raw Parquet still uses the same object name for the replacement generation when
the registered generation is live.

Before enabling `--purge-rank-maps` on an existing deployment, finish any pending rank map
publications from workers that replace maps in place. Apply the Metadata Storage database migration
and deploy the internal and public Metadata Storage services. Then restart the VID Labeler and
VID Rank Builder with versions that use the original snapshot time for ordering, before running
the new deletion worker with rank map deletion enabled.

### Upgrade or roll back a deletion deployment

For a fresh installation, apply the Metadata Storage migration, deploy its
internal and public services, and provision the deletion worker and queue
before submitting a request. When enabling parallel publication, finish the
internal and public Metadata Storage rollouts before starting the updated
deletion workers.

Use the following steps when upgrading a preview deployment or rolling back to
an internal Metadata Storage server that predates parallel publication. That
server can recover only one pending raw replacement per deletion.

1. Pause new deletion submissions. Keep the compatible Metadata Storage
   servers and deletion workers running. Use the CLI's `status` command to
   track active requests. Follow the [retry steps](#monitor-and-retry-a-deletion)
   for any failed WorkItems and wait for active deletions to finish, including
   cleanup and release of their provider fences. The normal CMMS rollout
   checks the synthetic fixture for unfinished work before stopping its worker.
2. Stop the current worker pool. For an upgrade, apply any required Metadata
   Storage migration. Deploy the internal and public Metadata Storage services,
   then deploy workers and the CLI from the intended release.
3. Resume submissions once the compatible servers and workers are running. To
   retry a terminal preview failure, verify that its publication journal and
   provider fence are clear, then submit a new request.

### Upgrade from the prerelease labeled-file deletion worker

The Metadata Storage migration stops if a labeled-file publication is still
pending. Skip this procedure if the installation never ran a prerelease worker
that rewrote labeled files. On installations that ran it, complete these steps before
applying `relax-legacy-publication-sidecar-requirements.sql`:

1. Pause deletion submissions. Let the old worker finish accepted requests and
   reconcile any prepared labeled-file publications with the old worker.
2. Stop all old deletion workers and disable their access to the old publication
   API. Verify that no labeled-file publication remains prepared and uncommitted.
   The migration checks the journal but cannot prevent an old writer from adding
   an entry after that check.
3. Apply the migration and deploy the new Metadata Storage service and deletion
   worker before resuming deletion submissions. Keep the old workers stopped.

## Verify deletion with synthetic impressions

Run this check after deploying the deletion worker and before accepting
requests for real data. The `ImpressionDeletionSmokeTest` CLI writes and
uploads the synthetic data, submits a deletion request, and verifies the
stored results. You do not need to generate Parquet files by hand.

### 1. Set up a dedicated synthetic DataProvider

Follow the [EDP onboarding guide](README.md) to register a synthetic
DataProvider and give it its own Cloud KMS test key and GCS bucket. On the
fixture bucket, disable retention locks and object holds. Enable Object Versioning
to also verify that an unregistered archived generation stays outside the deletion scope.
Use this bucket only for synthetic data and run one smoke test per provider at a time.
Follow your market's [soft-delete retention policy](#manage-gcs-soft-delete-retention)
for fixture and request files.

Set the bucket label `edpa-deletion-fixture` to the first 32 lowercase hex
characters of the SHA-256 of the full, case-sensitive DataProvider resource
name. For example, replace `SYNTHETIC_PROVIDER_ID` and compute the value:

```shell
printf '%s' 'dataProviders/SYNTHETIC_PROVIDER_ID' | sha256sum | cut -c1-32
```

Configure `raw-prefix`, `managed-raw-prefix`, `private-stage`,
and, if needed, `rank-prefix` for this DataProvider. Use separate, nonoverlapping
paths in the dedicated bucket. Configure the upload watcher to recognize a
`done` marker under the raw prefix, using the
[normal Parquet upload path](parquet-onboarding.md#2-upload-daily-impressions).
The request staging path comes from the deployed worker's `input-prefix`.

### 2. Configure labeling for the sample impressions

Register a synthetic campaign with the entity ID `smoke-campaign`. Use a
model line that accepts the following columns; the CLI writes this schema
automatically.

| Parquet column | Type | Dispatcher mapping |
| --- | --- | --- |
| `event_id` | STRING | `event_id.id` |
| `event_time_usec` | INT64 | `timestamp_usec` |
| `campaign_id` | STRING | Campaign entity key |
| `reference_bucket` | UINT64 | A `profile_info.<UserInfo>.user_id_fingerprint` field |
| `secondary_user_id` | STRING | A `profile_info.<UserInfo>.user_id` field |

These must be the fixture's only two identity columns. Do not also map
either identity column to an event template or an entity key. To test rank
cleanup, enable a memoized model line that uses `secondary_user_id` as its
rank key. With `--purge-rank-maps`, the smoke test submits the target ID from
that column. Otherwise it submits the numeric bucket from `reference_bucket`.
Give the labeling and deletion workers access to the test KMS key
through their normal per-provider configuration.

### 3. Prepare credentials and choose dates

Use the market's deletion submitter certificate and the trusted roots for
both public API endpoints. Set Google Cloud Application Default Credentials
for the runner. The runner needs to read the deployed configuration, create
and read fixture objects, list their versions, stage the
deletion request, and encrypt and decrypt with the test key.

Choose two consecutive UTC dates covered by the active model line. Both dates
must be today or earlier, and neither date's folder can already contain
objects. Pass the first date; the CLI uses the following day automatically.
Create a private local directory to keep the encrypted request CSV for retries.

### 4. Run the smoke test to write and upload impressions

From the repository at the deployed release, replace the placeholders and
run:

```shell
mkdir -m 700 ./deletion-smoke-artifacts
bazel run //src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:ImpressionDeletionSmokeTest -- \
  --metadata-storage-public-api-target=METADATA_STORAGE_API_TARGET \
  --secure-computation-public-api-target=SECURE_COMPUTATION_API_TARGET \
  --tls-cert-file=DELETION_SUBMITTER_CERT_PEM \
  --tls-key-file=DELETION_SUBMITTER_KEY_PEM \
  --cert-collection-file=TRUSTED_ROOTS_PEM \
  --data-provider=dataProviders/SYNTHETIC_PROVIDER_ID \
  --scrub-storage-config=gs://EDPA_CONFIG_BUCKET/impression-scrub.properties \
  --kek-uri=gcp-kms://projects/TEST_PROJECT/locations/global/keyRings/TEST_RING/cryptoKeys/TEST_KEY \
  --first-event-date=YYYY-MM-DD \
  --artifacts-directory=./deletion-smoke-artifacts
```

Add `--purge-rank-maps` to test rank cleanup
with the memoized fixture. If either endpoint requires an explicit certificate
host, add `--metadata-storage-public-api-cert-host` or
`--secure-computation-public-api-cert-host`. The default wait is 30 minutes
for both uploads and another 30 minutes for deletion. To allow more time
for each stage, pass a duration such as `--operation-timeout=PT1H`.

### 5. Follow the upload, deletion, and verification

1. **Write and publish the impressions.** For each date, the CLI writes one
   Parquet file with a matching row and a control row. It uses the same two
   synthetic identities on both days. The data columns are encrypted with
   the test KMS key; the plaintext footer contains `event_date` so EDPA can
   register the file. With Object Versioning enabled, the CLI uploads two
   generations of `<raw-prefix>/<UTC-date>/smoke-<RUN_UUID>.parquet` to create
   an archive for verification. It uploads the empty `<raw-prefix>/<UTC-date>/done` marker
   last. Look for `Uploaded synthetic date ...` for both dates.
2. **Wait for the files to register and label.** The command waits for both
   uploads to reach `COMPLETED` and confirms that Metadata Storage registered
   the exact uploaded generations. If it cannot confirm this, it stops
   before submitting a deletion.
3. **Submit one reference bucket for deletion.** The request uses the CSV
   the command prepared before uploading. The CSV has a `reference_bucket`
   header and one data row: the bucket shared by the matching impressions.
   The command encrypts it with the test KMS key and saves
   `<RUN_UUID>.csv.enc` in the artifacts directory. The `Submitting` line
   prints the deletion resource name and the CSV path. The command waits for
   the overall request to reach `SUCCEEDED`.
4. **Reopen and check the files.** The command downloads the exact new
   generations registered in Metadata Storage and decrypts them. On the
   matching rows, both identity columns must be NULL. The control rows,
   event data, and campaign data must be unchanged. It checks encryption
   metadata on every Parquet column chunk and verifies that the file cannot be
   read without KMS. When the command created an archive, it confirms
   the archive is still available for the operator's separate cleanup. For rank cleanup,
   it checks that the
   matching assignments disappeared and that retained ranks, last-seen dates,
   and rank bounds stayed intact. The command prints `PASS` only after
   these checks. A request showing `SUCCEEDED` without `PASS` is not a
   completed smoke test.

### 6. Inspect a failure before starting another run

* **No uploads were reported:** Check the error and confirm the fixture bucket,
  KMS permissions, deployed configuration, and chosen dates.
* **Uploads were reported, but the command stopped before `Submitting`:**
  Check that the upload watcher saw both `done` markers and that labeling
  completed for both uploads.
* **A deletion was submitted, but the request did not reach `SUCCEEDED`:**
  Keep the deletion resource name, request UUID, and encrypted CSV from the
  `Submitting` line. Check the request and its WorkItems before retrying.
  If submission needs to be retried, run `ImpressionScrub` with the original
  request UUID and encrypted CSV. Do not rerun the smoke command or upload
  new fixtures.
* **The request reached `SUCCEEDED` but there was no `PASS`:** Keep the
  failure details and inspect the registered files and archives. The CLI
  leaves the synthetic objects in place. Use fresh dates for a new smoke test.

To retry the original submission, build or run the same release's
`ImpressionScrub` command. Use the original smoke test's TLS flags, API
targets, and certificate host overrides. Replace
`DEPLOYED_INPUT_PREFIX` with the `input-prefix` value in the deletion
worker's storage configuration. Include `--purge-rank-maps` only if it was used
on the original request.

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:ImpressionScrub -- \
  --metadata-storage-public-api-target=METADATA_STORAGE_API_TARGET \
  --secure-computation-public-api-target=SECURE_COMPUTATION_API_TARGET \
  --tls-cert-file=DELETION_SUBMITTER_CERT_PEM \
  --tls-key-file=DELETION_SUBMITTER_KEY_PEM \
  --cert-collection-file=TRUSTED_ROOTS_PEM \
  --data-provider=dataProviders/SYNTHETIC_PROVIDER_ID \
  --scrub-storage-config=gs://EDPA_CONFIG_BUCKET/impression-scrub.properties \
  --staging-prefix=DEPLOYED_INPUT_PREFIX \
  --request-id=ORIGINAL_REQUEST_UUID \
  --reference-bucket-column=reference_bucket \
  --input-format=edp-kms \
  --input-file=./deletion-smoke-artifacts/ORIGINAL_REQUEST_UUID.csv.enc
```

This resumes submission of the same deletion. It does not rerun the final
verification. Use the original fixture's registered generations and the
checks above to investigate the result.

## Submit a deletion

Create a one-column UTF-8 CSV file with a header of `reference_bucket`
and one bucket per row. Generate a fresh UUID for `--request-id`
and keep it with the CSV and options so you can retry the same request.
Use `--input-format plaintext` for an unencrypted file; the CLI
uploads it unchanged. Use `--input-format edp-kms` for a file encrypted
directly with the DataProvider's Cloud KMS key and no additional authenticated
data. The CLI uploads that ciphertext unchanged; only the worker decrypts it.
Direct Cloud KMS encryption limits the original CSV to 64 KiB.

Plan for up to about one million users per plaintext request when each user has one reference ID.
The reference IDs are numbers up to about four billion. Written as decimal digits in the CSV,
one million IDs take about 10.5 MiB with one ID per line and LF line endings. This should cover
most deletion requests. Use caution with files larger than 16 MiB or one million data rows:
the workers load the list into memory. Check memory and runtime at the planned worker
concurrency before submitting a larger request.

For example, build `//src/main/kotlin/org/wfanet/measurement/edpaggregator/tools:ImpressionScrub`
and invoke its launcher:

```shell
ImpressionScrub \
  --metadata-storage-public-api-target=METADATA_STORAGE_API_TARGET \
  --secure-computation-public-api-target=SECURE_COMPUTATION_API_TARGET \
  --secure-computation-public-api-cert-host=SECURE_COMPUTATION_CERT_HOST \
  --tls-cert-file=DELETION_SUBMITTER_CERT_PEM \
  --tls-key-file=DELETION_SUBMITTER_KEY_PEM \
  --cert-collection-file=TRUSTED_ROOTS_PEM \
  --data-provider=dataProviders/DATA_PROVIDER_ID \
  --staging-prefix=gs://PRIVATE_STAGING_BUCKET/scrub-requests \
  --request-id=REQUEST_UUID \
  --scrub-storage-config=gs://EDPA_CONFIG_BUCKET/impression-scrub.properties \
  --reference-bucket-column=publisher_reference_bucket \
  --input-format=plaintext \
  --input-file=REFERENCE_BUCKETS_CSV
```

Use the deletion worker's storage configuration. Before staging the request or
reserving its WorkItem, the CLI checks that the column supplies a VID labeler
user ID or user ID fingerprint for the selected EDP. Make sure the submitting
account can read the storage configuration and the VID labeling configuration
it references. If the Metadata Storage server certificate requires a host
override, add `--metadata-storage-public-api-cert-host`.

## Coordinate deletion with uploads, labeling, and corrections

The time Metadata Storage accepts the request is the cutoff for raw file versions.
New labeling work is held if any input was uploaded at or before the cutoff
or its upload time is unknown. Work already claimed can finish. When the
request only covers raw storage, uploads with verified newer versions can
continue labeling throughout staging and publication.
Publication waits for older work already running; queued older work resumes
after deletion completes. During publication, Metadata Storage asks callers
to retry registrations of older or unverified versions after the deletion.
If the request includes rank-map deletion, new work that uses cumulative rank
maps waits from the time the request is accepted. Verified clean uploads that
label directly can continue. The rank worker validates the request, waits for
work still using the old maps, and lists the registered rank maps. It uses the
CSV to find the entries to remove. After it verifies the replacements, Metadata
Storage records the checkpoint and releases the rank fence in one transaction.

When the request reports `RANKS_CLEANED`, verified clean uploads can resume
memoized labeling. The planner then lists raw file registrations in Metadata
Storage, and batch workers validate the Parquet schema as they process each
registered generation. An older registered generation can have no match if it
predates the column and Cloud Storage confirms it is no longer current. Older work and
upload corrections still wait for the deletion to reach `SUCCEEDED`, which
requires verified raw publication and cleanup of staged replacements.

### Publication and recovery

Rank cleanup and raw publication have separate WorkItems and fences when rank
deletion is enabled. Metadata Storage checks the responsible attempt before
allowing publication and checks again before recording a cleanup checkpoint.
If an item fails, use the request status to identify the incomplete phase
and retry its failed WorkItem. If a raw file fails processing, the worker logs
its URI and generation and increments
`edpa.impression_deletion.parquet_file_processing_failures`. The remaining
files continue processing. The retry reuses recorded results and checks files
that are still outstanding. The request keeps its reservation until every
registered file has been checked and cleanup succeeds. Deploy both updated Metadata Storage servers and the updated worker
before enabling coordinated deletion. Finish active preview deletions before
upgrading either service or the worker.

### Upload corrections and replays

Deletion and upload correction run in the order they are accepted for the same
provider:

* **Correction accepted first:** Deletion returns `UPLOAD_HEALING_IN_PROGRESS`
  even if the correction is still waiting for approval. Follow the
  [upload healing runbook](../operations/healing-vid-labeling-uploads.md#inspect-a-correction)
  to inspect the correction and finish healing. Then retry the deletion.
* **Deletion accepted first:** Metadata Storage rejects new corrections with
  `IMPRESSION_DELETION_IN_PROGRESS`. After deletion and cleanup finish, retry
  with files that already reflect the deletion. Rejected corrections are not
  queued. Unrelated uploads with only verified post-cutoff inputs can continue labeling.
  Memoized rank work waits if that step could copy ranks being deleted.

While a batched deletion is active, the EDP can submit new uploads that already
exclude the requested identifiers. If an upload reuses an in-scope object name, the deletion still processes the
exact older generation when it remains registered. At publication, the worker also
checks for older versions that registered after the request was accepted. If an in-scope
generation required for deletion is missing, the request stays active so the
operator can investigate and retry.
Pause replays and outstanding reads of in-scope versions outside the managed
labeling pipeline. The Metadata Storage fence drains VID labeling and
availability sync, but cannot stop third-party GCS writers or a Results Fulfiller
that has already loaded an older generation. Use an isolated, synthetic EDP for
the first cloud test.

### Uploads that reuse object names

If a clean upload reuses an existing name after admission, its new generation
is left unchanged. A registered older generation with matching buckets moves to
a verified replacement in managed raw storage. A registered generation without
matches keeps its original location. Keep it available for labeling and healing.
Delete the unregistered original under the market's archive policy.

When healing runs afterward, it reads the registered replacement at its exact
URI and generation. Metadata Storage records the original upload location and
verified creation time, which the dispatcher checks against the approved upload
marker. If neither a verified creation time nor the exact original object is
available, recovery stops rather than approving an unverified file.

## Monitor and retry a deletion

The CLI waits at most 30 seconds for each request to Metadata Storage or Secure Computation.

The operator who submits the request is responsible for monitoring it through
completion. Keep the original `--request-id`, input file, and options. The CLI
prints the deletion resource name and state. A successful CLI exit means the
request was submitted; it does not confirm deletion or cleanup.

1. If the CLI is interrupted or reports that the planner could not be queued,
   rerun the original command with the same request ID, unchanged input file,
   and options, even if the CLI printed no resource name. This resumes the
   same request and queues the planner if it is missing. An accepted request
   can block the next deletion for the EDP before its planner is queued.
2. Use the printed resource name with Metadata Storage's
   `GetImpressionDeletion` RPC to check the overall request. If a WorkItem
   reaches `FAILED`, resolve the cause and use Secure Computation's
   `RetryWorkItem` RPC on that item. Then continue monitoring the overall
   deletion.
3. Wait for the deletion resource to reach `SUCCEEDED` before confirming
   deletion and cleanup. A single WorkItem finishing or a GCS purge still
   pending under a retention policy is not confirmation. `REJECTED` means
   preflight failed before any files changed. If you need to submit a new
   request after either terminal state, correct any preflight issue and use a
   new request ID.

## When temporary file cleanup is blocked

The worker records a batch or finalizer attempt before it can upload temporary
Parquet or rank-map replacements. Before deleting the temporary files, the
finalizer closes batch staging to new writers and verifies that Storage has
acknowledged the older uploads. An empty object listing alone does not prove
that an in-progress upload will not appear later.

If the worker uses a custom Cloud Storage role, grant it
`storage.objects.update` on writer records under the EDP's private
deletion-manifests prefix. The worker updates these records when it starts or
settles an attempt and when it closes batch staging before cleanup. Individual
uploads use separate session and confirmation objects.

If a worker exits before Storage confirms an upload, the request stays active
and another deletion for the same EDP cannot start. The worker error identifies
the unresolved attempt and its writer record under the request's private manifest
prefix. Escalate an unresolved upload to the storage operator; do not delete
the records or treat elapsed time as proof of cleanup. Keep writer, session, and
confirmation records available for the whole request.
An older writer record can be left behind if Storage saves it but the worker does
not receive the response. The recovery worker cannot verify records written by
that older protocol. Finish active requests and stop workers that use an earlier
protocol before enabling the new worker.

## Retiring a deletion's planning records

The worker keeps the sealed plan, batch manifests, and receipts in
the EDP's private staging bucket. Worker versions with staging upload tracking
also keep records for batch and finalizer uploads. Those records do not cover
planner writes. Retries use these objects to resume the request. There is no
age-based cleanup rule for this prefix: a deletion may stay active and need
these records for longer than a fixed retention window.

Include these records in operator maintenance. Before removing a request's
records:

1. Check `GetImpressionDeletion` for the full resource name. Remove records only
   after the request reports `SUCCEEDED` or `REJECTED`. A failed or expired WorkItem
   does not make a request terminal.
2. Confirm the planner, batch workers, and finalizer for the request have finished
   or that their instances have stopped and Storage has confirmed any outstanding
   writes finished or were canceled. Check earlier attempts as well as the latest
   attempt, including interrupted planners. If a planner was interrupted and
   its writes cannot be confirmed, retain the entire prefix and request CSV and
   escalate to the storage operator. Keep the records for any other unconfirmed
   write as well. A quiet queue or an empty object listing is insufficient.
3. Remove only
   `<private-staging-prefix>/deletion-manifests/<plan-work-item-id>/`, including
   records from abandoned planning attempts. The plan WorkItem ID is
   `del-<hash>-plan`, where `<hash>` is the first 32 lowercase hexadecimal characters
   of SHA-256 over the full deletion resource name, without a trailing newline.
   Verify that the prefix has no live or noncurrent objects left.

After the same terminal-state and writer checks, retire the exact CSV generation
from the configured request input prefix according to the market's policy. Keep
access restricted until any retained generation expires. Do not set a fixed
age-based expiration on active input files: if the original generation is lost,
resubmitting the same deletion with a new generation cannot recover it.

This maintenance only removes private job records and the request input. The
worker verifies replacements and staging cleanup before marking the deletion
successful.

## Sizing a deletion for a 48-hour target

For approximately 4.5 million live Parquet files (15 months at 10,000 files
per day), start with capacity for **100 Confidential Space VMs**, each with
**16 vCPUs and 64 GiB of memory** (for example, `n2d-standard-16`). Set a
starting JVM heap limit of `-Xmx40G` in the worker's `java_tool_options` to
leave room for native buffers, the workload container, and the operating
system. This is a sizing recommendation; verify it with your file sizes
and Parquet row groups.

Set the worker managed instance group's `max_replicas` to at least 100.
Check regional CPU and VM quota, and verify that the group can reach and
sustain 100 active workers under load. Set these properties before
submitting the request:

```properties
max-concurrent-batches=100
max-files-in-parallel=20
```

This allows up to 2,000 files in flight across the worker pool. Start with
20 per VM. Increase that limit only if a load test shows more throughput
without memory pressure or increased retries. Keep the default batch size
limits initially so the queue can spread work across the pool.

Aim for **at least 50 file generations processed per second** in a representative
synthetic run. With 100 VMs and 20 processing slots per VM, 75% utilization
means 1,500 slots are busy on average. If a generation takes 30 seconds on
average to check and, when needed, rewrite and verify, 1,500 slots process
50 generations per second. That is about 25 hours for 4.5 million generations.
At 60 seconds per generation and the same utilization, 25 generations per
second takes about 50 hours. Count registered older generations and
include a realistic share of files that need rewriting. Watch VM memory,
Cloud Storage and Cloud KMS throttling, and retries.

The throughput target applies to parallel file staging. One worker publishes
rank maps, and one finalizer publishes up to eight raw replacements at once
by default. Measure each publication phase separately from staging. Verified
clean uploads that need rank maps start labeling again after rank cleanup,
while raw staging and publication continue.

In the dev benchmark, the pool reached ten `n2d-highmem-8` VMs with up to 20
files in flight per worker and 50 files per batch. Staging 10,000 encrypted
files with 100,000 rows each took 6 minutes 41 seconds. Forty percent of the
files matched. The finalizer used eight concurrent publications and published
4,002 replacements in 2 minutes 49 seconds, about 24 per second. The request
finished in 15 minutes 24 seconds, including worker startup and rank cleanup.
Use representative files and match rates to measure both stages for your
market. [Dev benchmark](https://github.com/world-federation-of-advertisers/cross-media-measurement/actions/runs/49477308012/job/152312028812)

Measure elapsed time from request acceptance to `SUCCEEDED`. For rank-map
deletion, also record time from acceptance to `RANKS_CLEANED` to measure the
wait for memoized work. Record time under each publication fence separately.
Use the expected match rate and rank-map inventory in the load test. Include
retained day-only maps and live cumulative snapshots. Confirm that the combined
time fits within 48 hours before setting that expectation for production.

### Validate idle-only scale-in in the dev benchmark

An opt-in scaled dev deployment lets Pub/Sub request more workers and uses a
scheduled Cloud Function to remove drained VMs by name. After two minutes without
work, a worker finishes its current Pub/Sub pull and writes a drain marker to
its VM's guest attributes. It stays out of the queue until the instance group
removes it. A delivery received before the drain marker is written runs
through the ordinary WorkItem attempt and acknowledgment flow.

Run a full dev benchmark apply to install the function, its service account,
and the worker template together. During finalization, compare the instance
IDs in the function's scale-in logs with the VM running the finalizer. Verify
that the finalizer completes on the same VM and that the group reaches zero
after its last worker drains. Leave enough files in the benchmark to keep the
finalizer active for at least one scheduler tick after the batch workers drain.

After the benchmark, deploy the usual dev profile to restore automatic
scale-in. If drained workers remain past several scheduler ticks, check the
function logs and verify that the worker rollout reached its
target version. The function only requests removal for running instances
whose guest attributes confirm the worker has drained.

## Run the repository cloud acceptance test

Normal Halo deployments to dev, Head, and QA run a small, self-seeding test
against an isolated synthetic provider. See the
[cloud acceptance test](../../src/test/kotlin/org/wfanet/measurement/integration/k8s/README.md#impression-deletion-acceptance-test)
for the test scope, dev reruns, and test credential setup. Markets verifying
their own deployment can use the [synthetic smoke test](#verify-deletion-with-synthetic-impressions).
