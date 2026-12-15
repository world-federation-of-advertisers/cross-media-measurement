# Reporting Spanner CLI Tools

Command-line tools for Reporting operators that act directly on the Reporting
databases.

## `BackfillBasicReportExternalReportIds`

Backfills `BasicReport.external_report_id` on stored `BasicReport`s.

Legacy `BasicReport`s written through the internal `InsertBasicReport` method may
omit this field even when an associated `Report` exists. Dashboard queries use the
field as a report key, so missing values cause unrelated reports to be grouped
under the same null key and prevent requisition metadata from joining to the
report.

Run the tool with `--help` for usage information.

### What it does

Every `BasicReport` in a terminal state (`SUCCEEDED`, `FAILED` or `INVALID`),
across all `MeasurementConsumer`s, is examined one `MeasurementConsumer` at a
time and one page at a time. Use `--cmms-measurement-consumer-id` to restrict
the scan. Use `--create-time-after` to restrict which `BasicReport`s are
eligible for updates; older rows are still considered when checking that a
Report is not already claimed.

For each `BasicReport` missing `external_report_id`, the tool reads the
associated `Report` from Reporting Postgres using either of these explicit
links:

1.  `Report.details.basic_report` equals the full `BasicReport` resource name.
2.  `Report.create_report_request_id` equals the stored
    `BasicReport.create_report_request_id`.

Some integrations deliberately reuse the Report's external ID as the
BasicReport's external ID without storing either explicit link. For those
integrations, `--match-external-basic-report-id` adds a third candidate when a
Postgres Report with that external ID exists. This option requires
`--cmms-measurement-consumer-id` so the convention is enabled only for a known
integration.

When the available links resolve to exactly one `Report`, its existing
`external_report_id` is copied into the `BasicReports` Spanner row without
changing the report state. The tool first plans the complete selected scope and
requires a one-to-one mapping in both directions. If any `BasicReport` maps to
multiple Reports, or any Report maps to multiple `BasicReport`s, a real run
fails before issuing any writes. A dry run reports every conflict. If no
`Report` is found, the `BasicReport` is logged and skipped. No new identifiers
are minted.

Run with `--dry-run` first. Resolve every ambiguous mapping before applying the
backfill. Unresolved rows may remain when no trustworthy link exists; they are
left unchanged.

### Examples

This assumes that the `BackfillBasicReportExternalReportIds` target has been
built. For brevity, the examples do not include the full path to the
executable.

*   Report what would change without writing to either database:

    ```shell
    BackfillBasicReportExternalReportIds \
      --spanner-project=PROJECT \
      --spanner-instance=INSTANCE \
      --spanner-database=reporting \
      --postgres-cloud-sql-connection-name=CONNECTION \
      --postgres-database=reporting-v2 \
      --postgres-user=USER \
      --cmms-measurement-consumer-id=MEASUREMENT_CONSUMER_ID \
      --match-external-basic-report-id \
      --create-time-after=2026-06-01T00:00:00Z \
      --dry-run
    ```

*   Apply the backfill by rerunning the command without `--dry-run`.

The tool uses Application Default Credentials for Spanner and Cloud SQL IAM
authentication. See the database-access instructions below for the required
operator identity and permissions.

## `ExportBasicReportEventGroups`

Exports a CSV of candidate report-to-EventGroup associations for one DataProvider.
The command uses only read transactions. It does not repair reports, ReportingSets,
provider identities, or metrics, and needs no dashboard deployment.

Pass the provider's resource name with `--data-provider=dataProviders/PROVIDER_ID`.
Every emitted EventGroup must exist for that provider in the report owner's
Reporting EventGroup directory. Populated summary provider IDs must agree with
the selection; foreign consumer summaries are excluded. Unknown or conflicting
ownership is omitted. No other provider's EventGroup or provider identifiers,
metrics, report titles, or request payloads are exported. Reports with zero
eligible EventGroups are omitted, including reports whose ownership cannot be
verified. The output is intended to be shared; underlying database credentials
still belong to the operator.

Each CSV row contains `MeasurementConsumer`, `BasicReport`, linked `Report` when
present, report `CreateTime` in UTC, `State`, selected `DataProvider`, `EventGroup`,
and `Sources`. All report states and already-valid reports are examined. Creation
dates describe report creation, not the measurement period. Duplicate references
across result groups, weeks, and repeated components collapse into one row per
BasicReport and EventGroup.

The sources distinguish the evidence:

*   `RECORDED_RESULTS`: EventGroups recorded in saved component summaries.
    References are resolved independently; broken components, missing ReportingSet
    IDs, and inconsistent or incomplete metrics do not block valid associations.
*   `COMPONENT_REPORTING_SET`: reachable membership of a saved component's
    ReportingSet when that component has no recorded EventGroup summaries.
*   `REQUEST_REPORTING_SET`: reachable membership of stored request ReportingSets,
    used only when no result-backed associations could be exported and the report
    has no recorded EventGroup IDs.
*   `CAMPAIGN_GROUP`: reachable membership of the report's Campaign Group, used
    only when the preceding sources yield no eligible EventGroups and the report
    has no recorded EventGroup IDs. The selected provider must be requested, or
    the legacy request must have no explicit provider or ReportingSet scope.

When recorded EventGroup IDs exist but none are eligible for the selected provider,
the report is omitted instead of widening to its Campaign Group. Stored request
ReportingSet references that yield no eligible EventGroups also stay omitted;
a broader Campaign Group cannot override an explicit other-provider-only request.

Multiple sources for the same EventGroup are separated by `|`. A populated saved
scope is not widened to its component ReportingSet. ReportingSet traversal follows
both operands of UNION, DIFFERENCE, and INTERSECTION and terminates cycles. Those
sources are candidates and may include EventGroups beyond the measured scope;
filters and historical catalog changes can also affect the association. This
export does not certify the original request, stacked order, metric correctness,
or nonzero impressions. Missing catalog evidence remains a gap rather than an
unverified identifier in the output.

Build `//src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/gcloud/spanner/tools:ExportBasicReportEventGroups`
and run its launcher in the same environment used for the backfill tools:

```shell
ExportBasicReportEventGroups \
  --data-provider=dataProviders/PROVIDER_ID \
  --spanner-project=SPANNER_PROJECT \
  --spanner-instance=SPANNER_INSTANCE \
  --spanner-database=REPORTING_DATABASE \
  --postgres-cloud-sql-connection-name=PROJECT:REGION:INSTANCE \
  --postgres-database=REPORTING_POSTGRES_DATABASE \
  --postgres-user=READ_ONLY_DATABASE_USER \
  > report-event-groups.csv
```

Share `report-event-groups.csv`. Standard output contains only CSV; completion
counts and sanitized failures go to standard error. The complete export is staged
before writing standard output, and a database failure exits nonzero. No `--dry-run`
or partial-matching opt-in is needed. Use existing database-reader permissions;
do not grant mutation permissions for this export. A direct Postgres connection
can use `--postgres-connection-url=R2DBC_URL` instead of the Cloud SQL flags.
Keep credentials out of shared files and use the existing authenticated runtime
for Cloud SQL. Optional `--create-time-after=RFC3339_TIMESTAMP` limits the scan.

## `BackfillBasicReportReportingSets`

Backfills
`ResultGroup.MetricMetadata.ReportingUnitComponentSummary.external_reporting_set_id`
on stored `BasicReport`s.

`BasicReport`s written through the internal `InsertBasicReport` method can
contain two related inconsistencies: a component summary can omit
`external_reporting_set_id`, and `BasicReport.external_campaign_group_id` can
refer to an ordinary primitive or composite ReportingSet instead of a Campaign
Group. A valid Campaign Group is a non-empty primitive ReportingSet whose
`CampaignGroupId` points to itself.

The temporary public read fallback serves a blank component without
`reporting_set`. This tool repairs references on stored reports by reusing or
creating ReportingSets with exact recorded membership. It preserves existing
ReportingSets, saved metric values, and result metadata. See
[issue #4289](https://github.com/world-federation-of-advertisers/cross-media-measurement/issues/4289).

Run the tool with `--help` for usage information.

### What it does

Every `BasicReport` in state `SUCCEEDED`, across all
`MeasurementConsumer`s, is examined one `MeasurementConsumer` and one page
at a time. Use `--create-time-after` to restrict this to `BasicReport`s
created after a given time. A bounded run cannot establish that the full
environment is ready to remove the fallback.

For a report that already references a valid Campaign Group, the tool validates
every component, including those with populated ReportingSet IDs:

*   For a caller-supplied ReportingSet component, the ReportingSet ID in the
    stored request is authoritative. The tool verifies that it identifies a
    non-empty primitive or resolvable composite ReportingSet, uses that
    ReportingSet's EventGroups for membership validation, and preserves the
    exact ID and any filter.
*   For a DataProvider component, the tool resolves membership from its
    `event_group_summaries`. A blank `cmms_data_provider_id` is filled only
    when the stored request explicitly identifies DataProvider components,
    every EventGroup resolves uniquely to the same requested DataProvider,
    and the metric identities agree. A unique EventGroup owner alone does
    not prove that the component was intended to be a DataProvider component.
    Populated, consistent DataProvider IDs are preserved. Custom ReportingSet
    components keep their intentionally blank DataProvider ID.

A populated DataProvider ReportingSet ID must resolve under the report's consumer
and name an unfiltered primitive with exactly the recorded component membership.
Missing or contradictory references block the whole report, including reports
whose component IDs are all populated. Valid populated IDs are preserved.

Every resolved EventGroup key must belong to the Campaign Group universe. For a
DataProvider component, the tool reuses an unfiltered primitive ReportingSet
under the Campaign Group when its membership is an exact match, or creates one
otherwise. It never substitutes that unfiltered ReportingSet for a
caller-supplied ReportingSet component.

For a report whose Campaign Group reference is instead a non-empty ordinary
primitive ReportingSet with no `CampaignGroupId`, the tool treats that
ReportingSet as evidence of the caller's intended Campaign Group. It resolves
DataProvider components from the MeasurementConsumer's EventGroup directory and
caller-supplied ReportingSet components from the stored request and ReportingSet
membership. It uses the union of all component EventGroups as the replacement
Campaign Group universe. The referenced ReportingSet's EventGroups must appear in
that union and must exactly match at least one component; the report may contain
additional EventGroups in other components. Only when all components resolve
and those consistency checks pass does the tool:

1.  reuse or create an equivalent non-empty primitive, self-linked Campaign
    Group with exactly the report's EventGroups;
2.  change `BasicReport.external_campaign_group_id` to that valid Campaign
    Group; and
3.  populate DataProvider component summaries under the valid Campaign Group
    while preserving the exact IDs of caller-supplied ReportingSet components,
    including their filter semantics.

Ordinary Campaign Group references are migrated even when every component ID
is populated. A report is already valid only when its Campaign Group is valid
and its component identities need no repair.

Before changing the Campaign Group, the stored result-group count must match any
stored request, and every group must contain at least one result. Missing, extra,
or empty groups block the whole report before either database is changed.

Legacy reports with no stored result-group specs can migrate using their recorded
DataProvider component identities and EventGroups only when all component
ReportingSet IDs are blank. A populated component ID has no request evidence
proving whether its identity must be preserved, so it blocks a Campaign Group
change. Every report without stored specs must contain at least one result group,
every group must contain results, and every result must contain component
summaries with populated DataProvider IDs, even when its Campaign Group is
already valid.

By default, a legacy report needing repair must have the same ordered
DataProvider components and the same component EventGroup membership across
results within each group. Different groups may use different reporting units,
and EventGroup membership is a set: order and repeated copies of the same ID do
not change it. For example, `[eg1, eg1]` and `[eg1]` have the same membership,
while `[eg1, eg2]` and `[eg1]` conflict. The backfill preserves every saved
EventGroup summary and metric value; it does not remove repeated metadata.

`--allow-partial-legacy-results` permits restoration when some nonempty results
omit components recorded in another result of the same group. One result must
contain all components recorded in that group; each other result must retain
the same identities, exact EventGroup membership, and relative component order.
For example, results with A+B and A are eligible. Results with A+B and A+C, or
with conflicting EventGroups for A, remain blocked. A result with stacked
incremental reach must retain a prefix of that ordered component list and have
one stacked value per retained component, so omissions cannot shift indexed
metric positions. Missing components and metric values are never reconstructed.

The option applies only to this standalone command and only to legacy reports
without stored request specs. It does not relax normal report creation or
ReportingSet validation. Existing ReportingSets still require exact membership;
partial EventGroup overlap is never enough. Empty results, conflicting
identities, and unsafe references remain blocked. Completed repairs count as
already valid on a subsequent default run, without the option.

The component membership, metric identity, Campaign Group universe, and
linked-result checks still apply. The tool does not infer custom component
identities or reconstruct request specs from results. After migration, reruns
validate the populated IDs under the valid Campaign Group without remapping them.

These checks validate identity repair against stored metadata. Agreement among
saved results cannot detect a provider, result group, or time interval omitted
from every saved result. The readiness flag does not certify completeness of the
original report request.

Every result must contain the same number of custom component summaries as
ReportingSets in its stored request. For DataProvider components, each result
must have a resolved summary for every requested provider, including providers
without metric entries. Blank provider IDs are resolved before checking this
coverage. Missing summaries, including empty summary lists, leave the whole
report unchanged, count as unresolved components, and keep readiness at `no`,
even when existing summary ReportingSet IDs are complete. Partial metric entries
remain valid when summaries cover every requested component.

A caller-supplied ReportingSet component must name the same MeasurementConsumer
as the `BasicReport`. Its recorded component EventGroups must match the
referenced primitive's membership or the EventGroups reachable through a
composite, including the number of occurrences of each EventGroup ID. A
foreign-consumer key or conflicting EventGroup metadata blocks the report in
both dry-run and applied runs and keeps readiness at `no`. Populated consumer
IDs in recorded EventGroup summaries must also match the report's consumer;
blank legacy consumer IDs remain supported. These checks run before a report
is counted as already valid.

For a composite reference with no `CampaignGroupId`, the tool recursively
collects the EventGroups from every referenced primitive ReportingSet. Set
operations and filters affect population semantics, but every referenced
EventGroup must appear in the report's component union. Unlike an ordinary
primitive reference, a composite does not need to match one component exactly.
The replacement Campaign Group contains the complete report union. Stored
measurement bases must resolve to primitives whose EventGroups are contained in
the expression's universe. Missing or nonprimitive bases, or bases introducing
other EventGroups, block the report. Compiled bases may omit expression leaves
that cancel algebraically. Every stored weighted union must retain at least
one primitive basis, and every expression operation must be a recognized union,
difference, or intersection. These checks also apply to custom composite
components. Incomplete unions and invalid operations block the whole report.

The original primitive or composite ReportingSet is never modified. The
Campaign Group change and all component IDs are written to the `BasicReport` in
one Spanner mutation. Creating or finding the replacement Campaign Group in
Postgres is idempotent.

A Campaign Group change is not attempted when the `BasicReport` has a linked
`ReportResultId`. Those results contain ReportingSet references that this tool
cannot safely rewrite. The report is left completely unchanged, counted under
`Linked results blocking migration`, and the run reports that the read-path
fallback is not ready for removal.

If different reports reuse the same ordinary ReportingSet reference but contain
different EventGroup unions, each distinct union resolves to its own Campaign
Group. The tool does not force those reports into one shared universe.

The tool does not guess. A missing, empty, cyclic, incomplete, or
already-assigned Campaign Group reference is left unchanged. A report is also
left unchanged when a component has no EventGroups, references an unknown
EventGroup, has a blank DataProvider without explicit request evidence or
unique membership, identifies a custom ReportingSet that is missing, empty,
or invalid, needs a Campaign Group change but has an
existing ReportingSet ID without stored request evidence of its identity,
disagrees with the custom component identity stored in the request, omits an
EventGroup contained in the referenced Campaign Group source, or has linked
results that would also need migration. These rows are counted as blocking, the
scan continues, and the environment is reported as not ready to remove the read
fallback.

No Campaign Group or component ReportingSet is created and no `BasicReport`
is updated unless every component summary that needs resolution can be
resolved and the metric identities are consistent. A blank DataProvider ID
with explicit request evidence is checked even if the component ReportingSet
ID is already populated.

Entries in `metric_set.reporting_set_components` carry no membership, so an
entry missing `external_reporting_set_id` cannot be backfilled. A populated
custom metric ID must belong to the validated component identity set for that
result group. Metric entries may be reordered or cover only some requested
components. Every DataProvider metric key and every provider ID in
`metric_set.component_intersections` must agree with the stored request and
have a resolved component summary in the same result. A provider named only
in the request or in another result is not enough. Blank summary provider IDs
are resolved from supported request and EventGroup evidence before this
coverage check. Intersections do not require separate component metric entries.
The tool does not rename conflicting metric keys or change metric values.

Missing metric ReportingSet IDs and conflicting metric identities are checked
before any writes, including on reports whose summary IDs are complete. The
entire report is left unchanged and counted as blocking. The summary reports
`Unresolvable metric_set components`, `Conflicting metric_set identities`, and
`DataProvider identities filled` separately.

### Operator flow

1.  Confirm that all report writers have been upgraded and the internal
    Reporting servers keep `--validate-insert-basic-report` and
    `--validate-create-reporting-set` enabled. Both default to `true`.
2.  Run an unbounded `--dry-run` against the intended environment. Review
    `Standard reports backfilled`, `Partial legacy repairs available`, the
    blocking counts, and the per-report warnings. Both categories are reported
    automatically; no separate counting option is needed.
3.  If the plan is acceptable, run the same tool without `--dry-run`. It
    validates each report before creating Campaign Groups or component
    ReportingSets, then updates that report. A conflicting report is left
    unchanged while the scan continues through other reports. By default,
    eligible partial legacy reports are counted and skipped. To restore only
    their recorded components as well, first preview with
    `--dry-run --allow-partial-legacy-results`, then apply with
    `--allow-partial-legacy-results`. Other blocking checks remain enforced.
4.  If any rows are blocking, save the diagnostics. Ask the report owner to
    compare the original request, the exact referenced ReportingSets and
    filters, and the source results when available. Repair stored data only
    through a separately approved, evidence-backed process. Do not guess an
    ID, blindly rename metric keys, or mutate ordinary ReportingSets.
5.  After a justified repair, rerun an unbounded dry-run and then an applied
    run. If the intended identity cannot be proven, the migration remains
    incomplete and readiness must stay `no`.
6.  Verify completion with an unbounded default dry-run. A completed partial
    repair needs no further opt-in. Keep the read fallback until the completion
    conditions below are met.
    The fallback tolerates blank summary ReportingSet IDs; it does not repair
    invalid Campaign Groups or contradictory metric identities.

### After the backfill

The public read path temporarily tolerates a `BasicReport` whose component
summaries still lack `external_reporting_set_id`: it omits `reporting_set`
rather than failing, so an incomplete resource is served without any error.

An applied, unbounded run reports `Ready to remove read-path fallback: yes`
only when no examined `SUCCEEDED` row remains blocked by these checks. This
is a check of the scanned rows, not a guarantee about other states or future
writes. A bounded run never reports ready because it does not examine older
rows. A dry-run reports ready only when it finds that no writes or Campaign Group
migrations would be needed.

Each such `BasicReport` is logged once per read, at `WARNING`, by the Reporting
public API server:

```
BasicReport <id> of MeasurementConsumer <id> has N component summary/summaries
without external_reporting_set_id.
```

After a successful unbounded run, that warning staying quiet confirms that no
new incomplete records are being written. If it recurs, a write path is still
storing incomplete component summaries.

This is intended as a one-time cleanup after fixing the writers, rather than a
recurring backfill job. The internal Reporting servers now enable
`InsertBasicReport` and `CreateReportingSet` validation by default. Callers must supply a valid
self-linked primitive Campaign Group and consistent component ReportingSet
identities when inserting a completed report. Deployments that temporarily
disable validation must fix their callers before treating a quiet warning as a
permanent guarantee. See [Validating Reporting writes](/docs/operations/validate-reporting-writes.md)
for the two rollout switches and the standalone custom ReportingSet exception.

The tolerance in the read path should be removed only once the warning has
stayed silent over a sustained period, not on a schedule.

### Concurrency

Do not run two instances of this tool against the same environment at the same
time.

Each run builds its own in-memory view of the `ReportingSet`s that already exist
under a Campaign Group. If two runs read that view before either has created a
`ReportingSet` for the same missing membership, both create one. The minted
`external_reporting_set_id` is a random UUID, so there is no unique constraint
to violate: neither run fails, and neither summary reports anything unusual. The
result is duplicate `ReportingSet`s with identical membership under the same
Campaign Group, which silently defeats the reuse the tool otherwise guarantees.

There is no lock or lease. Serialising runs is the operator's responsibility.

### Database access

The tool reads and writes the Reporting Spanner database, and reads and writes
the Reporting Postgres database. `BasicReport`s are stored in Spanner while
`ReportingSet`s are stored in Postgres, so both must be reachable.

Credentials come from
[Application Default Credentials](https://cloud.google.com/docs/authentication/application-default-credentials).
There is no credentials option: the Spanner client falls back to Application
Default Credentials, and the Postgres connection uses Cloud SQL IAM database
authentication, which resolves them as well.

#### Identify the service account to run as

The Postgres schema is created by the internal Reporting server's schema-update
init containers, so the service account that server runs as owns the reporting
tables. In PostgreSQL only a table's owner can grant access to it, so running
the tool as that same service account avoids provisioning any additional
database credentials.

Its Cloud SQL IAM database username is the value the internal Reporting server
passes as `--postgres-user`:

```shell
kubectl get deployment postgres-internal-reporting-server-deployment \
  -o jsonpath='{.spec.template.spec.containers[0].args}' | tr ',' '\n' | grep postgres-user
```

For a deployment provisioned by the Reporting Terraform this is
`reporting-v2-internal@PROJECT.iam`, corresponding to the service account
`reporting-v2-internal@PROJECT.iam.gserviceaccount.com`.

#### Authenticate as it

```shell
gcloud auth application-default login \
  --impersonate-service-account=SERVICE_ACCOUNT_EMAIL
```

Then pass its database username, the value read above, to `--postgres-user`.

That service account already holds `roles/cloudsql.instanceUser`,
`roles/cloudsql.client` and `roles/spanner.databaseUser`, so no further database
setup is required. To impersonate it, your account needs
`roles/iam.serviceAccountTokenCreator` on it. The Reporting Terraform grants
this to every member of `reporting_operators`; a deployment not provisioned by
that Terraform must grant it separately.

Running as a human user instead requires provisioning a separate identity: a
`roles/cloudsql.instanceUser` grant, a `CLOUD_IAM_USER` Cloud SQL user, table
privileges granted by the table owner, and `roles/spanner.databaseUser`.

### Examples

This assumes that you have built the `BackfillBasicReportReportingSets` target,
which outputs to `bazel-bin` by default. For brevity, the examples do not
include the full path to the executable.

*   Reporting what would change, without writing to either database

    ```shell
    BackfillBasicReportReportingSets \
      --spanner-project=halo-cmm-dev \
      --spanner-instance=dev-instance \
      --spanner-database=reporting \
      --postgres-cloud-sql-connection-name=halo-cmm-dev:us-central1:dev-postgres \
      --postgres-database=reporting-v2 \
      --postgres-user=reporting-v2-internal@halo-cmm-dev.iam \
      --dry-run
    ```

*   Applying the backfill

    ```shell
    BackfillBasicReportReportingSets \
      --spanner-project=halo-cmm-dev \
      --spanner-instance=dev-instance \
      --spanner-database=reporting \
      --postgres-cloud-sql-connection-name=halo-cmm-dev:us-central1:dev-postgres \
      --postgres-database=reporting-v2 \
      --postgres-user=reporting-v2-internal@halo-cmm-dev.iam
    ```

### Output

Each run ends with a summary of the `BasicReport`s examined, those already
valid, those updated, any blocking unbackfilled records, the Campaign Groups
repaired or migrated, the `ReportingSet`s reused and created, and any
components or linked results that block migration.

`Standard reports backfilled` counts repairs possible without the opt-in.
`Partial legacy repairs available` counts pending partial legacy repairs that
pass the other identity and membership checks, whether or not the option is
enabled. `Partial legacy reports backfilled` counts those repaired with the
option. In dry-run these backfilled counts describe proposed writes; in apply
they describe completed writes. `Backfilled` is the sum of standard and partial
repairs. The INFO log exposes `standardReportsBackfilled`,
`partialLegacyReports`, and `partialLegacyReportsBackfilled` respectively.
Already-valid reports are excluded from these repair counts.

Every mode also reports `Partial legacy skipped (opt-in disabled)` and
`Reports skipped by other checks`. Their sum is `Unbackfilled (blocking)`.
The first counts eligible partial reports skipped because
`--allow-partial-legacy-results` is absent; it is zero when the option is enabled.
The second counts reports blocked by the remaining checks, including in an
opt-in run. These are report counts, unlike the component-level diagnostics.
`Report writes suppressed by dry-run` counts proposed report updates that are
not written because of `--dry-run`; they are not counted as blocking skips.
The INFO log includes both mode flags and the corresponding
`partialLegacyReportsSkipped`, `otherReportsSkipped`, and
`reportWritesSuppressedByDryRun` counts.

For the same starting data containing one standard repair, one eligible partial
repair, and one report failing another check, the output is:

| Mode | Partial opt-in | Planned/applied repairs | Partial skipped | Other skipped | Writes suppressed by dry-run |
| --- | --- | --- | --- | --- | --- |
| Dry-run | Off | 1 | 1 | 1 | 1 |
| Dry-run | On | 2 | 0 | 1 | 2 |
| Apply | Off | 1 | 1 | 1 | 0 |
| Apply | On | 2 | 0 | 1 | 0 |

Combining `--dry-run --allow-partial-legacy-results` previews the opt-in plan;
it never writes. Remove `--dry-run` to apply that plan. The opt-in does not
guarantee that every report can be repaired.

A default run repairs standard reports and skips eligible partial reports. An
opt-in run repairs both categories, while rows that fail other checks remain
blocked. These counts do not promise that every market row can be repaired.

`Backfilled without request specs` is the subset of backfilled reports whose
repairs rely on stored results alone. In dry-run mode it counts proposed repairs;
in apply mode it counts completed repairs. It includes component repairs under
an already-valid Campaign Group as well as primitive and composite migrations,
and excludes blocked and already-valid reports. The log exposes the same count
as `backfilledWithoutRequestSpecs`.

Run with `--dry-run` first. A non-zero blocking count means some component
summaries would remain incomplete or some linked results cannot be migrated;
the per-`BasicReport` reasons are logged and the readiness result is `no`.

Check the reported `create_time` range as well. It covers only the
`BasicReport`s that were backfilled, so it can be compared against the window in
which the affected `BasicReport`s are known to have been created.

## Clean up abandoned report results

In the coordinated release with owned-attempt recovery,
`CleanupReportResults` is optional cleanup for unowned, unattached result trees
left before the upgrade. New owned attempts are recovered automatically by the
assembly job, so no recurring manual cleanup schedule is needed. Owned attempts
and attached trees are preserved regardless of their age or report state.

Use the environment's recorded upgrade completion time as a fixed
`--created-before` cutoff for every preview and deletion run. The cutoff applies
to tree creation time; the timestamp below is illustrative.

Preview candidates first; dry run is the default:

```shell
bazel run //src/main/kotlin/org/wfanet/measurement/reporting/deploy/v2/gcloud/spanner/tools:CleanupReportResults -- \
  --spanner-project=PROJECT \
  --spanner-instance=INSTANCE \
  --spanner-database=DATABASE \
  --cmms-measurement-consumer-id=CONSUMER_ID \
  --created-before=2026-11-01T00:00:00Z \
  --limit=1000 \
  --dry-run
```

Before deleting, pause all report-assembly workers, prevent new assembly jobs
from starting, and wait for existing workers and their in-flight RPCs to finish.
Suspending a Kubernetes CronJob prevents new runs but does not stop a run already
in progress. Add `--dry-run=false --assembly-paused` to perform deletion.
`--assembly-paused` confirms that this maintenance step has been completed; age
alone does not establish that a result tree is inactive.

The command rechecks the creation cutoff, absence of ownership, and association
in each deletion transaction, then deletes the parent and its children together.
Candidates are read in pages of 100, oldest first. `--limit` caps the number
examined per run.
Output contains external result IDs and examined/deleted/skipped counts.
`limit_reached=true` indicates that the run stopped at its cap. A
failure exits nonzero and reports partial progress; rerunning the command
safely picks up remaining candidates.

See the [pre-upgrade orphan cleanup guide](/docs/operations/cleaning-up-abandoned-report-results.md)
for deployment order, optional cleanup, and the pause and drain procedure.
