# Saved ranks for memoized VID labeling

Phase 1 registers two encrypted rank-index blobs per upload, model line, and subpool:

| Blob | Role |
| --- | --- |
| DAY_ONLY | Saved assignments for the fingerprints processed in this upload. Phase 2 reads these assignments. |
| SNAPSHOT | Cumulative assignments and last-seen dates. Phase 1 reads this state to renew, allocate, or free ranks and recover historical assignments. |

For a supported backfill, the same fingerprint can have historical rank 7 in DAY_ONLY and current rank 42 in SNAPSHOT. The backfill labels from 7; later forward processing preserves 42. Backfill eligibility and historical-snapshot selection still use the upload's maximum event date.

## Input selection and failure

The VidLabelingJob identifies the exact RawImpressionUpload. The labeler selects its nondeleted DAY_ONLY pointers for the requested model line and checks every expected subpool persisted on RawImpressionUploadModelLine. File-batch jobs reuse a cached index only for the same upload and selected subpool blobs.

An upload with completed pool assignment and zero ranked memberships uses an empty index without listing rank files. For ranked uploads, missing pointers, incomplete subpool coverage, unreadable objects, invalid encryption metadata, or checksum failures stop the attempt. There is no cumulative-snapshot fallback. An existing, checksum-valid empty DAY_ONLY is valid when the subpool assigned no ranks, for example after overflow; those impressions use the existing unranked path.

Index entry-count metrics describe the upload's saved assignments. They do not measure cumulative pool occupancy. A zero-record blob supplies no ranked-size header; the labeler does not invent a configured size for that observation.

## Retention and recovery

The rank worker that completes the handoff to labeling sweeps aged DAY_ONLY files for the model line across subpools. It deletes them only after its model-line execution completes or is invalidated with EVICTED_OUTPUT. Unfinished executions and processing failures retain their labeling inputs. Snapshots continue to supply rank expiry and historical lookup.

Cleanup removes object bytes before soft-deleting metadata so a failed deletion can be retried. Missing or unavailable owner metadata stops deletion. Processing failures retain files until recovery or nonretryable invalidation, which can increase storage for stalled work.

A redelivered, already-SUCCEEDED labeling job skips index reads and resumes its existing completion or availability finalization, even if its daily files have since aged out.

## First production rollout

There are no deployed memoized model lines or legacy publication attempts to
preserve. Keep intermediate cleanup disabled by leaving
`vid_intermediate_cleanup` unset.

1.  Roll out Metadata Storage through the normal deployment process. The
    internal deployment applies the Spanner migration before the API starts.
    Wait for the public and internal Metadata Storage rollouts to finish.
2.  Deploy VidRankBuilder and VidLabeler. Enable the first memoized model line
    only after the workers are ready.

The project's Update CMMS workflow follows this order when applying changes.
For operator-managed production deployments, follow the same order using the
[deployment guide](deployment-guide.md).

Already-completed output is not automatically relabeled. Replaying a SUCCEEDED job preserves its existing output. Use the approved eviction, replacement-upload, and healing workflow to repair identified affected outputs after checking their raw inputs and historical state.

## Scope

This change does not add anchored snapshots, daily replay, or arbitrary out-of-window historical reconstruction. Existing retention-window rejection and historical-rank collision handling remain unchanged.

## Reconcile VID intermediate objects

Phase 0 shard and merged objects may survive a worker crash. Keep them while
their upload and model line can still resume pool assignment or ranking.
Cleanup requires an exact registered owner and a completed or evicted model
line, without an active healing operation referencing it. The monitor reads
active operations and pages through their steps before authorizing cleanup.

Phase 1 begins a publication attempt in Metadata Storage before writing either
rank map. Metadata Storage allocates unique SNAPSHOT and DAY_ONLY destinations
and sets the publication deadline. Registering the pair commits both rows and
the attempt together. The monitor pages through expired, uncommitted attempts
for its configured provider and bucket. It looks up only the stored locations
within its configured rank roots, checks object age, and deletes the observed
GCS generations. Committed objects and existing registered paths remain readable.

Use report and delete modes only for incident maintenance. Follow the
[intermediate cleanup guide](../../src/main/terraform/gcloud/modules/edp-aggregator/README.md#vid-intermediate-cleanup)
to review the report before enabling deletion. The modes use separate checkpoints.

For future upgrades that change the publication contract after memoized processing
is active, pause new rank work and let old VidRankBuilder workers finish before
upgrading Metadata Storage. Resume rank work only after the upgraded Metadata
Storage replicas and new workers are ready.

Before rolling back either Metadata Storage API, disable cleanup, wait for active
cleanup invocations to finish, and stop and drain the rank builders that allocate
attempts. Keep cleanup disabled while older API replicas can serve requests.
Keep any bucket lifecycle fallback beyond the supported recovery window; an
age-only rule over the upload tree can remove retry inputs or historical snapshots.
