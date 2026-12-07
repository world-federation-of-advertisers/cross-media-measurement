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
   shared resolution rule. Keep the EDPA's shared configuration objects intact
   while older dispatcher or monitor revisions may still read them. Keep this configuration
   through the first release that switches readers to the shared rule.
5. Once all affected revisions use the shared rule, remove
   `event_template_version` from the dispatcher and monitor configs and remove
   the old PDP flag and mounted file from any external manifests. Restore these
   settings before rolling back to a revision that uses local versions.

Every selected Kingdom model line must have fulfillment configuration. A
legacy storage alias already configured for a non-cutover group can locate
impressions while the visible Kingdom model line supplies the version.

Population validation requires every population attribute active in the selected
version. Population filters referencing population attributes outside that
version are rejected, so newer fields cannot be silently treated as default
values for a historical population.


## Before upgrading the Reporting descriptor

Deploy Reporting with support for historical grouping fingerprints before
activating a descriptor that retires a grouping field. Preserve each field's
historical version range, path, and enum names while any stored results use it.
In particular, moving an existing field's `version_added` forward can make
results written for those earlier versions unreadable.

From the Reporting results **Spanner** database, export the result of:

```sql
SELECT DISTINCT GroupingDimensionFingerprint
FROM ReportingSetResults
```

Save one signed decimal integer per line, without a header, as
`stored-fingerprints.txt`. Use the Spanner database configured for report results,
even when the internal Reporting server also uses Postgres. If the deployment
has several results databases, repeat this check for each one.

Run the comparison with the current and proposed descriptor sets. Use absolute
paths for input files (Bazel runs the tool from a different directory). Set
`EVENT_MESSAGE_TYPE` to the configured fully qualified event message name:

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/common:CheckGroupingDescriptorCompatibility -- \
  --event-message-type-url="type.googleapis.com/${EVENT_MESSAGE_TYPE}" \
  --old-descriptor=/absolute/path/current.pb \
  --new-descriptor=/absolute/path/proposed.pb \
  --stored-fingerprints=/absolute/path/stored-fingerprints.txt
```

Exit code 0 means all supplied keys can still be read. A list of keys and exit
code 1 means the proposed descriptor cannot decode those keys with their
previous meaning. Keep the current descriptor until the historical
annotations are corrected or the affected results are migrated. Without the
export, the tool reports *possible* incompatibilities; it cannot tell whether
those fingerprints occur in stored results.
