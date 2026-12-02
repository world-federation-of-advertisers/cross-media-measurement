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

The acceptance test is limited to the provisioned synthetic dev deployment.
Wait for the dev worker, queue, and fixture bucket to be deployed before running
the test. The test may delete all archives under the fixture's EDP.
Use the provisioned test launcher once it is available.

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
data-provider=dataProviders/edpa-scrub-cloud-fixture
model-line=modelProviders/MP/modelSuites/MS/modelLines/ML
staging-prefix=gs://halo-cmm-dev-edpa-scrub-fixture/requests
raw-impressions-first=gs://halo-cmm-dev-edpa-scrub-fixture/raw/2026-01-01/file.parquet
raw-impressions-second=gs://halo-cmm-dev-edpa-scrub-fixture/raw/2026-01-02/file.parquet
raw-registration-first=dataProviders/edpa-scrub-cloud-fixture/rawImpressionUploads/UPLOAD_ONE/files/FILE_ONE
raw-registration-second=dataProviders/edpa-scrub-cloud-fixture/rawImpressionUploads/UPLOAD_TWO/files/FILE_TWO
impression-metadata-first=dataProviders/edpa-scrub-cloud-fixture/impressionMetadata/METADATA_ONE
impression-metadata-second=dataProviders/edpa-scrub-cloud-fixture/impressionMetadata/METADATA_TWO
labeled-sidecar-first=gs://halo-cmm-dev-edpa-scrub-fixture/labeled/model-line/ML/2026-01-01/1111111111111111111111111111111111111111111111111111111111111111.metadata.binpb
labeled-sidecar-second=gs://halo-cmm-dev-edpa-scrub-fixture/labeled/model-line/ML/2026-01-02/2222222222222222222222222222222222222222222222222222222222222222.metadata.binpb
other-model-impressions=gs://halo-cmm-dev-edpa-scrub-fixture/labeled/model-line/OTHER_ML/2026-01-01/3333333333333333333333333333333333333333333333333333333333333333
vid-rank-object=gs://halo-cmm-dev-edpa-scrub-fixture/ranks/rank-index
reference-bucket-column=reference_bucket
reference-bucket=42
encrypted-reference-bucket=43
event-id-column=event_id
vid=19
input-kms-key=gcp-kms://projects/halo-cmm-dev/locations/global/keyRings/edpa-scrub-fixture/cryptoKeys/impressions
secure-computation-target=v1alpha.secure-computation.dev.halo-cmm.org:8443
metadata-target=system.edp-aggregator.dev.halo-cmm.org:8443
cert-file=/path/to/client.pem
key-file=/path/to/client.key
cert-collection-file=/path/to/roots.pem
```

Pass the environment variable through Bazel's `--test_env` and run the
`//src/test/kotlin/org/wfanet/measurement/edpaggregator/impressionscrub:ImpressionScrubCloudTest` target explicitly.
The test submits through the CLI, waits for each WorkItem, checks both rewrite
results, the EDPA catalog references, and archived generations. It verifies that the other model line and
rank artifact retain their original generations.
