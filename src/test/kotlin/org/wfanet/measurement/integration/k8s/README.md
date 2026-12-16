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

### Run the dev benchmark

After the small test succeeds and dev is idle, run **Update CMMS** again with
**dev** and **Apply** selected. Set **Impression deletion scale files** to
`500` for the pilot and turn off **Run tests** and the standalone small-test
checkbox. A value of `0` selects the ordinary deployment profile.

For another benchmark on the deployed scale profile, set the file count and
clear **Apply**. The workflow runs only the benchmark and verifies the VM
profile before seeding.

To deploy a recovery fix and keep the benchmark worker profile, use the same
benchmark file count with **Apply** and **Deploy a compatible fix for a stuck
synthetic deletion**. The workflow skips seeding a new run.

The scale profile allows up to 10 Confidential Space VMs, each with 64 GiB of
RAM and up to 20 files in flight for staging. Each batch WorkItem receives at
most 50 files. The finalizer publishes or cleans up to eight files at a time
on its VM. The group uses normal autoscaling, including scale-in during the run.
The test writes 100,000 synthetic impressions per file. Sixty percent of files
have no match, 30% have one matching row, and 10% have 25 matching rows. It
writes and registers a small rank-map fixture directly. It prints seed, rank,
raw batch, publication, and verification times, then checks every catalog
generation and reads sample encrypted files for each match pattern.

Use the pilot to observe worker startup and files completed per minute. For a
run targeting an hour of active processing, choose a file count based on the
measured rate, capped at 20,000 files and 500 GiB of generated inputs. Record
the active VM count and backlog during the run. A run that drains before the
group reaches 10 active VMs is a pilot, even if the deletion succeeds.

The deployment holds the dev slot until the test completes. It uses the same
dedicated synthetic provider as the small test. It scales to zero when idle,
and the next ordinary deployment restores the small worker profile. The
test logs the deletion resource name and fixture run ID so operators can
investigate a failure before starting another run.
