# Model-line event-template version migration

`ModelLine.event_template_version` is the immutable population-field contract
shared by the PDP, EDPA VID labeling and the EDPA results fulfiller. It selects
the fields active in that version from a descriptor set that may contain newer
fields. A descriptor must support the requested version.

The version selects population fields within the CMMS instance's configured
event-message schema. It does not select an event-message type or a descriptor
set for each model line.

## Version resolution

| Kingdom ModelLine lookup | Result |
| --- | --- |
| A positive version is set | Use the stored version |
| The model line exists and its version is unset | Use v1 |
| An invalid version is set | Reject the version |
| The lookup fails, including `NOT_FOUND` | Preserve the lookup failure |

Reporting, the PDP, EDPA VID labeling, and the EDPA results fulfiller use this
rule. The EDPA dispatcher and monitor validate descriptor support before
claiming work and must have read access to each configured descriptor blob.
The resolved version is pinned in new VID-labeling WorkItems and carried
through the memoized labeling phases. Already queued work keeps its pinned
version.

## Deployment order

1. Apply the Kingdom Spanner migration adding the nullable `ModelLines.EventTemplateVersion`
   column, then deploy the Kingdom API supporting the field and initialization RPC.
2. Supply an explicit positive version when creating new model lines.
   `ModelRepository` and `MeasurementSystem` create commands require
   `--event-template-version`. `ModelRepository populations create` also requires
   this flag to validate historical populations with a newer descriptor set.
   The existing PDP and EDPA VID-labeling configurations continue to supply
   their established versions until those consumers migrate.
3. Before enabling the v1 default, initialize every still-usable historical
   line whose VID outputs require v2 or later. As the owning ModelProvider, use its
   established population and labeling version:

   ```shell
   ModelRepository <connection-and-TLS-flags> model-lines set-event-template-version \
     --name=<model-line-resource-name> --event-template-version=<established-version>
   ```

   Repeating the same version is idempotent. Changing an initialized value fails
   with `FAILED_PRECONDITION`. Existing v1 lines can leave the field unset.
4. Deploy the PDP and EDPA VID-labeling dispatcher and monitor that use the
   shared resolution rule. Keep the local version settings while any older
   dispatcher, monitor, or PDP revision may still read them. Existing PDP CUE
   overlays can still set `modelLineEventTemplateVersionsConfigPath`; the new
   PDP accepts and ignores the resulting flag. Keep these settings through
   the first release that switches readers to the shared rule.
5. Once all affected revisions use the shared rule, remove
   `event_template_version` from the dispatcher and monitor configs. Remove
   `modelLineEventTemplateVersionsConfigPath` from external PDP overlays before
   using a template that no longer accepts it, or remove the legacy flag from
   manifests that set it directly. Then remove the mounted version file. Restore
   the old settings before rolling back to a revision that uses local versions.

Every selected Kingdom model line must have fulfillment configuration. A
legacy storage alias already configured for a non-cutover group can locate
impressions while the visible Kingdom model line supplies the version.

Population validation requires every population attribute active in the selected
version. Population filters referencing population attributes outside that
version are rejected, so newer fields cannot be silently treated as default
values for a historical population.

## Before upgrading VID-labeling workers

The new workers reject raw event mappings to any field annotated as a population
attribute, including fields outside the model line's selected template version.
If neither the current configs nor queued or in-flight WorkItems contain those
mappings, no config change or drain is needed. Otherwise, before upgrading
the workers:

1. Remove all population fields from `event_template_field_mapping` in both the
   dispatcher and monitor configs. Keep declared demographic inputs required by
   the model in `labeler_input_field_mapping`.
2. Make sure the dispatcher and monitor use the corrected configs before
   creating more work. Let affected queued and in-flight WorkItems finish on
   the old workers, or regenerate that work using the corrected configs.

Each WorkItem carries a copy of the mappings. Updating the shared configs does
not repair an existing WorkItem, and retrying it does not refresh its mappings.

## Before upgrading the Reporting descriptor

Deploy Reporting with support for historical grouping fingerprints before
switching descriptors. Pause Reporting result assembly and post-processing and
let their active runs finish. Switch the descriptor on all Reporting result
readers and writers before resuming those jobs. During rollback, keep readers
and writers that support historical grouping fingerprints while the new
descriptor is active. If you roll back to an older writer, leave result
assembly paused until a compatible writer and descriptor are in place. Keep
readers that can decode the keys already stored: reverting to the previous
descriptor alone can make new results unreadable.

### Optional check for reports with stored results

Moving a grouping field's `version_added` forward, or changing its path or enum
names, can make stored results that used that field unreadable. Check stored
grouping fingerprints if those reports must remain readable and you are
unsure whether they exist. This includes completed reports and reports whose
results are stored but still need post-processing. You can skip the export if
you know neither group used the changed fields, or if any affected reports may
be left unreadable and rerun.

To check, keep the current descriptor in place and leave result assembly and
post-processing paused. From the Reporting results **Spanner** database, export
the result of this read-only query:

```sql
SELECT DISTINCT Results.GroupingDimensionFingerprint
FROM ReportingSetResults AS Results
JOIN BasicReports AS Reports USING (MeasurementConsumerId, ReportResultId)
WHERE Reports.State IN (3, 4)  -- UNPROCESSED_RESULTS_READY or SUCCEEDED
```

Save one signed decimal integer per line, without a header, as
`stored-fingerprints.txt`. Use the Spanner database configured for report results,
even when the internal Reporting server also uses Postgres. Repeat this check
for each results database. The export excludes failed reports and reports
whose results have not been assembled.

Run the comparison once with the current and proposed descriptor sets and the
export. Use absolute paths for input files (Bazel runs the tool from a
different directory). Set `EVENT_MESSAGE_TYPE` to the configured fully
qualified event message name:

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/common:CheckGroupingDescriptorCompatibility -- \
  --event-message-type-url="type.googleapis.com/${EVENT_MESSAGE_TYPE}" \
  --old-descriptor=/absolute/path/current.pb \
  --new-descriptor=/absolute/path/proposed.pb \
  --stored-fingerprints=/absolute/path/stored-fingerprints.txt
```

Exit code 0 means the stored grouping fingerprints can still be read. If the
checker prints keys and exits with code 1, those stored keys cannot be read
with their previous meaning. If you need to preserve those reports, keep the
current descriptor and resume the paused jobs until compatibility is restored.
Running without the export compares possible keys; it cannot tell you whether
any report with stored results is affected.
