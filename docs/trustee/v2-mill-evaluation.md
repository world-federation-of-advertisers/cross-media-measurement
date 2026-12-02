# TrusTEE v2 Mill Evaluation

This document describes how the TrusTEE v2 Mill evaluates a multimeasurement:
the inputs it reads, how it maps frequency vector positions to population
attributes, the pass that evaluates every query, the corrective pass that
small-cell suppression may require, and how the result reaches the Kingdom.

## Overview

A multimeasurement fans out into one `Requisition` per base vector. Each
`DataProvider` fulfills its requisitions with a frequency vector over the
measurement's VID sampling interval. Once every requisition is fulfilled, the
aggregator Duchy runs the Mill inside the attested TEE image. The Mill reads the
N base vectors, evaluates every `Query` of the computation over them, applies
noise and small-cell suppression, and returns one `MultimeasurementResult` with
a cell per query per grouping combination.

```mermaid
flowchart LR
  K["Kingdom<br/>Computation.multimeasurement"] --> H["Herald<br/>ComputationDetails"]
  D["DataProviders<br/>one vector per Requisition"] --> B["Requisition blobs"]
  H --> M["Mill (TEE)"]
  B --> M
  M --> I["Subpopulation index<br/>position → subpopulation"]
  I --> E["First pass<br/>all queries"]
  E --> S["Slice test<br/>per cell, per DataProvider"]
  S -- "a slice failed" --> C["Corrective pass<br/>affected cells only"]
  S -- "all or none failed" --> N["Noise"]
  C --> N
  N --> T["Result threshold<br/>per cell"]
  T --> R["MultimeasurementResult<br/>to the Kingdom"]
```

## Inputs

The Herald copies what the Mill needs from the system API `Computation` into
`TrusTeeV2.ComputationDetails`:

*   `queries`: the `Query` messages to evaluate.
*   `population_spec`: the `PopulationSpec` of the measurement's model line, as
    subpopulations of VID ranges, each with packed event template attributes.
*   `event_descriptor`: the event message type those attributes are written
    against, so that the Duchy needs no event template configuration of its
    own.
*   The VID sampling interval of the `MeasurementSpec`, which every base vector
    shares. This field is not yet in `ComputationDetails`.

Each fulfilled requisition carries a `vector_index`. Queries address base
vectors by that index, and the indexes of a computation's requisitions cover
`0` to `N - 1` exactly once.

The Mill fails the computation, without retrying, when its inputs are
inconsistent:

*   the vector indexes do not cover `0` to `N - 1` exactly once;
*   a vector's length does not match the `PopulationSpec` and the sampling
    interval;
*   a query names a vector the computation does not hold;
*   a vector was built against a different `PopulationSpec`. Each fulfillment
    carries the fingerprint of the `PopulationSpec` the `DataProvider` built its
    vector from, which the Mill compares with the fingerprint of the
    `PopulationSpec` the Kingdom pinned for the measurement. Both are the same
    hash over the serialized public `PopulationSpec`.

Every byte of a vector is a valid count, so its values need no further check.

## Frequency vector layout

A `DataProvider` builds its vector with `FrequencyVectorBuilder`. The global
index of a VID is the rank of its salted FarmHash fingerprint among all VIDs of
the `PopulationSpec`, with ties broken by VID (`InMemoryVidIndexMap`). For a
population of size `P` and sampling interval `[start, start + width)`, the
vector covers global indexes from `floor(P * start)` up to
`floor(P * (start + width)) - 1`, wrapping past `P - 1` to `0`. Position `p`
therefore holds global index `(floor(P * start) + p) mod P`.

Positions are not VIDs, so the Mill cannot apply attribute filters or groupings
without the same rank order.

## Subpopulation index

The Mill rebuilds the rank order from the `PopulationSpec` inside the TEE:

1.  Hash every VID with the shared salted hash (`VidHashing`), the same function
    `VidIndexMap` uses.
2.  Sort the VIDs by hash, then VID, over primitive arrays.
3.  Replace each sorted VID with the index of the subpopulation whose VID range
    holds it, giving a table from global index to subpopulation.

The interval bounds are computed in single precision exactly as
`FrequencyVectorBuilder` computes them, so that the Mill's positions line up
with the `DataProviders`' vectors.

Separately, the Mill resolves each subpopulation's attributes. It parses each
packed event template against `event_descriptor` and keeps the population
fields that are enum-valued and set, keyed by `<template name>.<field name>`,
for example `person.age_group` → `YEARS_18_TO_34`.

Building the table costs O(P log P) time. Peak memory is about 12 bytes per VID
while sorting, and the table keeps 4 bytes per VID.

## Query evaluation

Each `Query` reads as `SELECT reach, frequency, impressions FROM summands WHERE
vid_filter GROUP BY grouping_paths`.

### Compilation

Before reading any vector data, the Mill compiles each query:

*   `summands` and every reach clause become arrays of vector indexes.
*   The `vid_filter.attributes` map becomes a pass or fail flag per
    subpopulation.
*   `grouping_paths` become a group id per subpopulation, one per distinct
    combination of attribute values. A path that a subpopulation does not set
    groups as unset.
*   Each group gets an accumulator with a frequency histogram of
    `max_frequency` bins, an impression total, and a reach count per
    `DataProvider`.

Attribute filters and grouping therefore cost one table lookup per position,
not per-VID attribute resolution.

### First pass

The first pass reads the N vectors as aligned chunks covering the same positions
in every vector, and computes, for every cell:

*   The frequency histogram, folded at `max_frequency`. Reach and frequency
    read off it; reach is the sum of its bins, so it needs no counter of its
    own.
*   The impression total, the sum of the counts.
*   The reach of each `DataProvider` in the cell (`slice_reach`): the number of
    the cell's VIDs that the `DataProvider`'s summand vectors reached. This is
    the only input to the suppression test, which decides whether the cell
    needs a corrective pass.
*   The fingerprint that seeds the cell's noise, folded over each passing VID's
    summand counts in position order.

The corrective pass needs nothing carried over from the first pass beyond the
set of failed `DataProviders` for each cell.

```
for each position p, in order:
  s = subpopulation[p]
  for each query q:
    skip if q's attribute filter fails for s
    skip if q has reach clauses and none holds at p
    f = sum of counts at p over q's summands
    skip if f == 0
    acc = q's accumulator for the group of s
    acc.histogram[min(f, 127) - 1] += 1
    acc.impressions += f
    acc.fingerprint = fold(acc.fingerprint, p, q's summand counts at p)
    for each DataProvider with a summand count > 0 at p:
      acc.slice_reach[DataProvider] += 1
```

A reach clause holds when the VID's count is greater than zero in at least one
vector of every reached set and zero in every vector of the unreached set. A VID
passes the filter when any clause holds.

Time is linear in the number of positions times the summands and clause sizes
of all queries. Memory is the chunk of each vector in flight, the accumulators,
and the subpopulation table, so the vectors never need to be held whole.

Each cell's histogram has 127 bins, the most a base vector holds for one VID,
and the query's `max_frequency` bins are folded from it, the last bin taking
every higher frequency. The same histogram feeds the impression clip below.

The result of evaluation is one unnoised cell per query per group, with reach as
the sum of the histogram. Every group the `PopulationSpec`'s subpopulations
produce has a cell, including groups that no VID reached.

## Suppression and the corrective pass

The attested image fixes the noise mechanism and the small-cell suppression
thresholds, so neither travels with the computation.

A cell's slice for a `DataProvider` is the VIDs in the cell that the
`DataProvider`'s summand vectors reached, counted once per VID. After the first
pass, each slice of each cell takes the noised minimum-reach test:

*   If every slice passes, the cell is emitted from the histogram it already
    holds.
*   If no slice passes, the cell is suppressed.
*   If some slices fail, the cell is rebuilt in a corrective pass in which each
    failed `DataProvider`'s vectors are read as zero. The zero applies wherever
    the cell's query uses those vectors, in its summands and in its reach
    clauses alike, so a failed `DataProvider` neither adds counts nor shapes
    which VIDs the cell covers. For example, if a cell covers the VIDs reached
    by both A and B and B's slice fails, the rebuilt cell covers no VIDs and is
    suppressed. The first-pass histogram cannot be corrected in place, because
    a VID's frequency is a sum across slices that the histogram does not
    separate.

The Mill evaluates at most two passes. The verdicts are taken once, on the
first pass's slices, and are final: the rebuilt cell is emitted as computed,
without testing its slices again. The corrective pass walks the vectors again
but evaluates only the cells that lost a slice. Reports with many thin cells,
deep breakdowns or short windows drop slices most often and come closest to two
full passes.

A `DataProvider`'s reported impression count is an upper bound on its reach in
every cell. If that count is below the threshold, the Mill removes the
`DataProvider`'s slices from every cell before the first pass, without
allocating any histogram for them. A count the `DataProvider` noised
is compared to the threshold directly. An exact count is pruned only when it
falls short of the threshold by more than the noise truncation bound, so that
the prune fires only where the noised test would fail anyway. The first Mill
release does not prune yet; the slice test reaches the same verdicts, so the
prune only saves work.

## Noise

Each emitted cell is noised deterministically, so that rerunning the same
computation returns the same figures. The noise is seeded from the measurement's
resource name, the query's `id`, the cell's grouping values, and the cell's
fingerprint as released: the first pass's fingerprint when no slice failed, or
the corrective pass's otherwise, which reads failed `DataProviders`' vectors as
zero. Each slice test is seeded likewise, but from its own fingerprint, over
the positions and counts of that `DataProvider`'s vectors alone. A failed
`DataProvider` therefore never influences the noise, on the released cell or on
another `DataProvider`'s slice test, and two unrelated measurements whose cells
hold the same data do not share noise. This
step also computes each cell's variance.

Reach and each frequency bin take a truncated-Laplace draw at sensitivity 1,
with the attested image's privacy parameters. Under noise the result thresholds
are required. The `QueryResult` reports the mechanism and the TrusTEE v2
methodology.

## Impressions

Every cell's impressions come from the vectors. The **total cell** of a query
also reports the `DataProviders`' own impression counts, which nothing else in
the result changes.

### Cell impressions

The clip search the EDP Aggregator uses for a `DataProvider`'s own impression
count runs over the cell's 127-bin histogram. It charges the attested image's
privacy parameters, draws Gaussian noise seeded like the cell's other noise in a
separate domain, and returns the impressions counted at a per-VID clip `c` it
chooses from the data, with their variance. The clip is chosen from noised
figures, so it may be used downstream. No cell is scaled or otherwise adjusted:
the impressions of a breakdown may add up to less than the `DataProviders`'
counts, because base vectors saturate each VID at 127 and the clip drops more
from heavy VIDs.

Without noise, as in tests, a cell's impressions are the exact sum of its summed
counts.

### Total cell

A query with no `grouping_paths` and no `vid_filter` has a single cell, which
covers every VID its summands reached: its **total cell**. Each fulfillment may
carry the `DataProvider`'s impression count for its vector, exact or noised as
the `DataProvider` chose; a `DataProvider` that sends an exact count accepts its
release. Impressions add across vectors, so when every summand vector of a total
cell carries a count, the cell reports:

*   impressions: the sum of the counts;
*   `impression_variance`: the sum of their reported variances, zero for exact
    counts. Reporting uses this variance as given, as it does for a custom
    direct methodology, whatever mix of exact and noised counts it covers;
*   the query's `impression_noise_mechanism`: `DETERMINISTIC_TRUNCATED_LAPLACE`
    if any count was noised, otherwise `NONE`.

When a summand carries no count, the cell keeps its own impressions from the
vectors. Reach and the frequency histogram always come from the vectors.

The cell is released or suppressed on its own noised figures (see below)
*before* the counts replace its impressions, so a `DataProvider`'s count, which
may be exact, never decides whether the cell is shown.

### Totals in reports

A BasicReport carries a total for every result group, window and reporting unit
or component, even when its `ResultGroupSpec` groups or filters by demographics:
the report compiler adds a total query, with the same summands and no grouping
or demographic filter, wherever one does not already exist. Filters that are not
demographic, such as the impression qualification filter, are applied by the
`DataProvider` when it builds the vector, so a vector's count already reflects
them. How the total appears in the BasicReport follows the Reporting result
format.

## Result thresholding

Each noised cell is then thresholded as a result in its own right, the same way
TrusTEE v1 and the EDP Aggregator threshold a result:

*   If the cell's noised reach is below `min_users`, or its noised impressions
    are below `min_impressions`, its reach and impressions are zero.
*   Its frequency histogram is folded down from the top bin. A bin whose noised
    count is below `min_users`, or whose frequency times count is below
    `min_impressions`, is zeroed and its count is added to the next lower bin,
    which is then tested in turn.

This is the second of two levels. The slice test, under Suppression and the
corrective pass, is the first: it decides which `DataProviders` contribute to
the cell, as each `DataProvider` decides whether it contributes to a TrusTEE v1
measurement.

## Result

The Mill packs the cells into a `MultimeasurementResult`, echoing each query's
`id`. Every cell is returned, so each query has the same grid of groups. A cell
that the slice test or the result threshold suppresses is returned with zero
metrics and `suppressed` set, which tells it apart from a group no VID reached.
The Mill sets the result on the computation as an unsigned, unencrypted
`result`. A multimeasurement `Result` has no aggregator certificate. The Kingdom
then completes the `Measurement`.

## Alternatives considered

*   **Load a precomputed VID index map.** `DataProviders` already build one per
    model line. This avoids the rebuild cost, but adds an input path into the
    Duchy and a trust point, since the TEE would have to verify that the map
    matches the `PopulationSpec`. The subpopulation index sits behind an
    interface, so this remains possible if the rebuild cost becomes a problem.
*   **No attribute filters or groupings.** This removes the need for the rank
    order, but drops the demographic breakdowns that multimeasurement exists to
    provide.

## Future optimizations

*   Compute one "reached" bitmask per position over the N vectors, so that
    every reach clause becomes two mask tests instead of reading counts per
    query.
*   Split chunks across threads with per-thread accumulators merged at the end.
    The accumulators hold integer sums, so the result is unchanged.
