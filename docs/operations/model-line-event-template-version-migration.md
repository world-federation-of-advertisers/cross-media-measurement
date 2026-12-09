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
   PDP accepts and ignores the resulting flag.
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
