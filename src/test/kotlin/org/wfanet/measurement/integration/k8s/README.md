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

The nightly Head deployment runs the small deletion test against
`dataProviders/edpa-scrub-cloud-fixture`. The test writes two dates of
KMS-encrypted Parquet, registers the exact file generations, and seeds two
rank maps with fixed entries. It does not run VID labeling. Before writing
anything, it checks that the worker, bucket, and key belong to the selected
synthetic environment.

The test uses the operator CLI to submit a plaintext request, an encrypted
request that also removes matching ranks, and a repeat request. It verifies
the remaining rows, rank entries, catalog generations and sizes, preservation
of archived versions and a control object, and removal of staging files. The test
removes only the verified run's synthetic registrations and exact object
versions afterward. Run data from a failed test is available for debugging.
A cleanup interrupted after verification resumes before the next seed.

### Run in dev

When dev is idle, run **Update CMMS** on the branch with **dev**, **Apply**,
and **Run the synthetic EDPA scrub acceptance test in dev** selected. The
workflow holds the dev deployment slot until the test completes. This opt-in
enables the synthetic provider's deletion endpoint for the deployment.

You can rerun the test on an idle, already deployed dev environment with
`tools/edpa-impression-scrub-dev test`. Use Google Cloud Application Default
Credentials with access to the fixture bucket, key, and synthetic upload rows
in EDPA Spanner. Use a gcloud identity that can fetch the dev test TLS credentials. Run only one test at a time.

### Provision the test identity

Before enabling the fixture in an environment, provision a dedicated TLS
client certificate trusted by that environment's EDPA server. Store the
certificate and private key as `edpa-deletion-submitter-tls-pem` and
`edpa-deletion-submitter-tls-key` in the environment's Secret Manager. Give
the deployment configuration service account access to the certificate only.
Give the test runner access to both. The server pins the certificate and
restricts deletion to the synthetic provider.
