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

Deploy the worker, its public Metadata Storage API, and the deletion queue as described in the
[impression deletion operations guide](/docs/edpaggregator/impression-deletion-operations.md#deploying-the-impression-scrub-worker).

The acceptance test seeds its own data in the provisioned synthetic dev
deployment. It can delete every archive under the fixture's EDP. The test
pins the EDP, API addresses, bucket, and KMS key, and checks the deployed
worker's storage configuration before seeding. The launcher supplies only
TLS credential file paths.

The test submits through the CLI and waits for each WorkItem. It checks the
removed identifiers, preserved fields, exact catalog generations, GCS
archives, and the absence of recoverable temporary replacements. The unrelated
object must keep its original bytes and generations.

### Running the synthetic dev lane

The dev stack provisions a Pub/Sub queue, a Confidential Space worker that scales
to zero, and a dedicated versioned bucket and Cloud KMS key. The worker is
configured only for `dataProviders/edpa-scrub-cloud-fixture`. It uses the
standard EDPA operator certificate for Secure Computation and for the public
Metadata Storage API. Publication RPCs on that API require the operator
certificate, and only the public API server calls the internal publication
journal. The worker's Google Cloud service account can use the fixture key
and list the fixture bucket. Object access is limited to the request, raw,
rank, archive, and private staging prefixes. It cannot access the control
objects or shared impression and rank buckets.
Ordinary providers keep their existing EDP key authentication.

With dev free, deploy the branch through **Update CMMS** for **dev** with **Apply**
enabled and select **Run the synthetic EDPA scrub acceptance test in dev**.
The workflow publishes and signs the worker image, sets up the queue and
metadata services, and holds the dev deployment slot through the acceptance
test. To rerun the test on an idle, already deployed dev environment, use
`tools/edpa-impression-scrub-dev test` from the dev box with Google Cloud
Application Default Credentials that can access the fixture bucket and test key,
and a gcloud identity that can fetch the existing dev operator TLS secrets.

Run only one acceptance job at a time; the dev workflow holds the deployment
slot throughout the test. A new run recovers a prior interrupted raw seed
before starting. It checks actual catalog registrations and finishes only a
verified incomplete fixture upload. It keeps registered objects and removes
only exact unregistered generations that carry the matching seed record.
It stops if it finds a raw file or incomplete upload it cannot attribute.

The test generates fresh synthetic identifiers, writes two days of encrypted
impression files and their archived generations, and registers them through
EDPA. Both requests use the fixed CSV header `reference_bucket`; the CLI selects
the Parquet column separately. The plaintext request preserves rank maps, the
encrypted request clears matching rank assignments, and the final request
deletes the remaining archives. The test verifies that an unrelated object and
its archived generations are unchanged. Runs reuse the synthetic EDP, so later
requests may delete private archives from earlier runs. Use the test output for
debugging.
