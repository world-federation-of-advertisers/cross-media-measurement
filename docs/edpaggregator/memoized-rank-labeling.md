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

Deploy VidRankBuilder and VidLabeler through the normal deployment workflow before enabling the first memoized model line. There are no active memoized model lines to migrate in this initial rollout.

Already-completed output is not automatically relabeled. Replaying a SUCCEEDED job preserves its existing output. Use the approved eviction, replacement-upload, and healing workflow to repair identified affected outputs after checking their raw inputs and historical state.

## Scope

This change does not add anchored snapshots, daily replay, or arbitrary out-of-window historical reconstruction. Existing retention-window rejection and historical-rank collision handling remain unchanged.

## Reconcile intermediate objects

Phase 0 shard and merged objects may survive a worker crash. Keep them while
their upload and model line can still resume pool assignment or ranking.
Cleanup requires an exact registered owner and a completed or evicted model
line, without an active healing operation referencing it. Recovery of
evicted output publishes a replacement upload with a distinct key. A missing,
ambiguous, or processing-failed owner does not make an object eligible.

Phase 1 writes a separate SNAPSHOT/DAY_ONLY pair for each attempt. Both keys
carry the same start time and attempt ID. Spanner accepts new registrations
for that attempt for 24 hours and allows cleanup after an additional five
minutes, only if the exact URI was never registered. Registration and cleanup
serialize on the same upload/model-line row. Request-ID replay still returns
the original committed result. Cleanup does not change DAY_ONLY retention or
remove referenced snapshots, including snapshots needed for healing.

Roll out the system and internal rank APIs before the new Phase 1 writer.
Keep legacy publication enabled until all old writers and in-flight
registration calls have drained. Only then set
`_vidRankLegacyPublicationClosed: true` on every internal EDPA API deployment.
The scheduled monitor leaves legacy attempts alone until that proof is
available. Roll out the monitor in report mode before enabling deletion. It
checks each eligible object's live metadata and deletes only the listed GCS
generation. Use the outcome counts to confirm there are no failed partitions.

Keep any bucket lifecycle fallback beyond the supported recovery window.
Avoid an age-only rule over the upload tree; an old object can still be a
retry input or a referenced historical snapshot. To roll back, disable
cleanup and drain active invocations before allowing old writers to publish
again. Keep the checkpoint prefix so a later run can resume.
