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

The worker needs the public Metadata Storage publication API and the scrub queue from the
[EDPA deployment guide](../../../../../../../../docs/edpaggregator/deployment-guide.md).

The acceptance test seeds its own data in the provisioned synthetic dev
deployment. It can delete every archive under the fixture's EDP. The test
pins the EDP, API addresses, bucket, and KMS key, and checks the deployed
worker's storage configuration before seeding. The launcher supplies only
TLS credential file paths.

The test submits through the CLI, waits for each WorkItem, and checks the
published data, catalog registrations, GCS archive generations, and the absence
of recoverable temporary replacements after each request. The unrelated object
must remain unchanged.

### Running the synthetic dev lane

The dev stack provisions a Pub/Sub queue, a Confidential Space worker that scales
to zero, and a dedicated versioned bucket and Cloud KMS key. Its only provider is
`dataProviders/edpa-scrub-cloud-fixture`. The worker connects to the public Metadata Storage
API over mutual TLS. The API limits the worker's certificate to the synthetic
provider and its allowed methods. Only the public server calls the internal
publication journal. The worker identity has no access to the shared impression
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

Run only one acceptance job at a time; the dev workflow holds the deployment
slot throughout the test. A new run recovers a prior interrupted raw seed
before starting. It checks actual catalog registrations and finishes only a
verified incomplete fixture upload. It keeps registered objects and removes
only exact unregistered generations that carry the matching seed record.
It stops if it finds a raw file or incomplete upload it cannot attribute.

The test generates fresh synthetic identifiers, writes two days of encrypted
impression files and their archived generations, and registers them through
EDPA. The plaintext and EDP KMS encrypted requests each clear a different
reference bucket. The test checks that the first request preserves the rank
maps, the second removes only matching rank assignments, and a final request
deletes the remaining archives. It verifies that the unrelated object and its archived generations
are unchanged. Runs reuse the synthetic EDP, so later requests may delete private
archives from earlier runs. Use the test output for debugging.
