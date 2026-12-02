# EDPA cloud test authentication

The EDPA cloud test uses Application Default Credentials to authenticate its
RequisitionFetcher requests. Credentials must support Google ID tokens:
service-account, Compute Engine, impersonated service-account, or identity-pool
Workload Identity Federation credentials with service-account impersonation.

GitHub Actions configures Workload Identity Federation automatically. For a
manual run using a user login, configure impersonated Application Default
Credentials for a service account allowed to invoke RequisitionFetcher:

```sh
gcloud auth application-default login --impersonate-service-account=SERVICE_ACCOUNT_EMAIL
```

The ID token audience is the configured RequisitionFetcher endpoint. Google's
credential library refreshes the token as needed throughout the test.

## VID labeling fixture wait

The fixture wait matches every seeded done blob by its GCS URI and generation.
Each upload must finish registration and have completed model lines before the
measurement fixtures are published. Uploads in `FAILED`, `CORRECTION_REQUIRED`,
or `REMOVED_WITHOUT_REPLACEMENT` fail setup immediately with their names and
states. Failed model lines also fail setup.

Read-only polling retries temporary `INTERNAL`, `UNAVAILABLE`,
`DEADLINE_EXCEEDED`, and `ABORTED` responses. Five consecutive failed polls stop
setup and retain the last RPC failure and pipeline state. Each RPC has a
30-second deadline; the overall pipeline wait remains limited to 60 minutes.

## Impression scrub acceptance test

The worker needs the private Metadata Storage publication API and the scrub queue from the
[EDPA deployment guide](../../../../../../../../docs/edpaggregator/deployment-guide.md).

Run `ImpressionScrubCloudTest` only against an isolated test deployment with
the attested impression scrub worker and queue enabled. The test deletes
archived impression objects, so use a freshly seeded synthetic DataProvider
whose entire impression scope is disposable. The test requires all its buckets
to have the label `edpa-scrub-fixture=true`. Create the impression buckets
with versioning enabled and a soft delete retention duration of zero. Do not
reuse buckets where soft delete was formerly enabled: disabling it does not
erase copies already retained.

Seed and register two encrypted raw Parquet files for different dates, each
with separate matching reference buckets for the plaintext and encrypted requests
and at least one unrelated row. Publish two
encrypted RecordIO impression files for different dates on one model line
using the VID Labeler key layout,
with the same target VID and at least one unrelated impression in each.
Create at least one archived generation of each of those four objects. Also
seed one payload on a separate model line and one VID rank artifact. The
test reads binary `BlobDetails` files for the labeled inputs. The fixture
DataProvider must only contain synthetic impressions.

Set `IMPRESSION_SCRUB_CLOUD_FIXTURE` to an absolute path to a Java properties
file, and give the test process Application Default Credentials for the
isolated fixture's buckets and synthetic KMS key:

```properties
data-provider=dataProviders/SYNTHETIC_EDP
model-line=modelProviders/MP/modelSuites/MS/modelLines/ML
staging-prefix=gs://FIXTURE_STAGING_BUCKET/scrub-requests
raw-impressions-first=gs://FIXTURE_BUCKET/raw/date-one/file.parquet
raw-impressions-second=gs://FIXTURE_BUCKET/raw/date-two/file.parquet
raw-registration-first=dataProviders/SYNTHETIC_EDP/rawImpressionUploads/UPLOAD_ONE/files/FILE_ONE
raw-registration-second=dataProviders/SYNTHETIC_EDP/rawImpressionUploads/UPLOAD_TWO/files/FILE_TWO
impression-metadata-first=dataProviders/SYNTHETIC_EDP/impressionMetadata/METADATA_ONE
impression-metadata-second=dataProviders/SYNTHETIC_EDP/impressionMetadata/METADATA_TWO
labeled-sidecar-first=gs://FIXTURE_BUCKET/labeled/model-line/ML/2026-01-01/1111111111111111111111111111111111111111111111111111111111111111.metadata.binpb
labeled-sidecar-second=gs://FIXTURE_BUCKET/labeled/model-line/ML/2026-01-02/2222222222222222222222222222222222222222222222222222222222222222.metadata.binpb
other-model-impressions=gs://FIXTURE_BUCKET/labeled/model-line/OTHER_ML/2026-01-01/3333333333333333333333333333333333333333333333333333333333333333
vid-rank-object=gs://FIXTURE_BUCKET/ranks/rank-index
reference-bucket-column=reference_bucket
reference-bucket=42
encrypted-reference-bucket=43
event-id-column=event_id
vid=19
input-kms-key=gcp-kms://projects/PROJECT/locations/LOCATION/keyRings/RING/cryptoKeys/KEY
secure-computation-target=SECURE_COMPUTATION_TEST_API_TARGET
metadata-target=EDPA_METADATA_TEST_API_TARGET
cert-file=/path/to/client.pem
key-file=/path/to/client.key
cert-collection-file=/path/to/roots.pem
```

Pass the environment variable through Bazel's `--test_env` and run the
`//src/test/kotlin/org/wfanet/measurement/edpaggregator/impressionscrub:ImpressionScrubCloudTest` target explicitly.
The test submits through the CLI, waits for each WorkItem, checks both rewrite
results, the EDPA catalog references, and archived generations. It verifies that the other model line and
rank artifact retain their original generations.

### Running the synthetic dev lane

The dev stack provisions a Pub/Sub queue, a Confidential Space worker that scales
to zero, and a dedicated versioned bucket and Cloud KMS key. Its only provider is
`dataProviders/edpa-scrub-cloud-fixture`. The worker connects to the existing system
API over mutual TLS. That server checks the worker's exact certificate and provider
on every scrub call, then forwards nine scrub methods over its private connection
to the internal catalog. The worker identity has no access to the shared impression
or rank buckets. The fixture key uses the worker's Google Cloud service account;
ordinary providers keep their existing EDP key authentication.

Once per dev installation, an authorized dev operator runs
`tools/edpa-impression-scrub-dev bootstrap-tls`. The public certificate is mounted
by the deployment job. The private key is stored in Secret Manager and is
available to the scrub TEE. Check the expiry before rolling out. If the key is
rotated, deploy the matching public certificate and restart the worker together.

With dev free, deploy the branch through **Update CMMS** for **dev** with **Apply**
enabled and select **Run the synthetic EDPA scrub acceptance test in dev**.
The workflow publishes and signs the worker image, sets up the queue and
metadata services, and holds the dev deployment slot through the acceptance
test. To rerun the test on an idle, already deployed dev environment, use
`tools/edpa-impression-scrub-dev test` from the dev box with Google Cloud
Application Default Credentials that can access the fixture bucket and test key,
and a gcloud identity that can fetch the existing dev operator TLS secrets.

The test generates fresh synthetic identifiers, writes two days of encrypted
impression files and their archived generations, and registers them through
EDPA. The plaintext and EDP KMS encrypted requests each clear a different
reference bucket. The test checks that the first request preserves the rank
maps, the second removes only matching rank assignments, and a final request
deletes the remaining archives. It verifies that labeled files and their
archived generations are unchanged. The test retains its synthetic fixtures
for debugging.
