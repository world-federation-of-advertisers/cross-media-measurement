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
KMS-encrypted Parquet, registers the exact file generations, and seeds two
rank maps with fixed entries. The test seeds the rank maps directly. Before
writing anything, it checks the worker configuration against the selected
environment's dedicated provider and storage.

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

### Synthetic test identity

The deployment and test use the committed `edpa_deletion_test_client` TLS
fixture. The public APIs trust it only when the environment enables synthetic
deletion. Metadata Storage limits deletion to the synthetic provider. The dev,
Head, and QA CMMS environment configurations each set
`IMPRESSION_DELETION_FIXTURE_ENABLED` for their own project.
