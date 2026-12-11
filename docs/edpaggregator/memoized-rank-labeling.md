# Reconcile VID intermediate objects

Phase 0 shard and merged objects may survive a worker crash. Keep them while
their upload and model line can still resume pool assignment or ranking.
Cleanup requires an exact registered owner and a completed or evicted model
line, without an active healing operation referencing it. The monitor reads
active operations and pages through their steps before authorizing cleanup. Recovery of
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
available. Roll out the batched rank check and paginated healing API before starting
the monitor in report mode. Use report mode before enabling deletion. It
checks candidates in bounded groups for one upload and model line and deletes
only the listed GCS generations. Use the outcome counts to confirm there are no failed partitions.

Keep any bucket lifecycle fallback beyond the supported recovery window.
Avoid an age-only rule over the upload tree; an old object can still be a
retry input or a referenced historical snapshot. To roll back, disable
cleanup and drain active invocations before allowing old writers to publish
again. Keep the checkpoint prefix so a later run can resume.
