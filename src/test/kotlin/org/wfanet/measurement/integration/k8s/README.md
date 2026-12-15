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

## Impression deletion acceptance test

The small deletion test runs after normal dev deployments, Head nightlies,
and QA release deployments. It uses
`dataProviders/edpa-scrub-cloud-fixture`. The test writes two dates of
KMS-encrypted Parquet, registers the exact file generations, and writes two
rank maps directly with fixed entries. Before writing anything, it checks the
worker configuration against the selected environment's dedicated provider
and storage.

The test uses the operator CLI to submit a plaintext request, an encrypted
request that also removes matching ranks, and a repeat request. It verifies
the remaining rows, rank entries, catalog generations and sizes, preservation
of archived versions and a control object, and removal of staging files. The test
removes only the verified run's synthetic registrations and exact object
versions afterward. Run data from a failed test is available for debugging.
A cleanup interrupted after verification resumes before the next seed.

### Run in dev

When dev is idle, run **Update CMMS** on the branch with **dev** and **Apply**
selected. Keep **Run tests** on to run the full deployment suite. For a stand-alone
deletion test, turn **Run tests** off and select **Run synthetic impression deletion
in dev even when Run tests is disabled**. The workflow holds the dev deployment
slot until the test completes.

You can rerun the test on an idle, already deployed dev environment with
`tools/edpa-impression-scrub-dev test`. Use Google Cloud Application Default
Credentials with access to the fixture bucket, key, and synthetic upload rows
in EDPA Spanner. Run only one test at a time.

### Recover an interrupted synthetic deletion

If a synthetic deletion is still active, let it finish before retrying a
normal deployment. The preflight checks this even while files are being prepared.

If a failed deletion prevents an update in dev, Head, or QA, use **Update CMMS**
with **Apply** and **Deploy a compatible fix for a stuck synthetic deletion**.
Select a build that can resume the active request's saved state. This rollout
skips the synthetic test so the existing deletion can finish first. The preflight
still blocks unfinished legacy WorkItems and fixture publications or fences that
do not belong to the active deletion.

After rollout, check the original request and retry its failed WorkItem if it
needs a retry. Wait for the existing request to succeed, including cleanup,
before starting another deletion test.

### Synthetic test identity

The test uses the existing EDPA cloud-test TLS identity (`data_availability_tls`)
with both public APIs. When the fixture is enabled, Metadata Storage allows this
identity to submit deletions only for the synthetic provider. The deletion worker
uses its own certificate to advance those requests.
