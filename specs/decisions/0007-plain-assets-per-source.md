---
status: accepted
date: 2026-12-17
supersedes: []
superseded_by:
governs: []
---

# 0007: Each source is plain Dagster code, not a row in a dataset-collection component

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from PR 6
(merged 2026-12-17) and the README before and after it. It holds only the reasoning those sources
state; where they state none, it says "reason not recorded".

## Question

How is a source written: as a row of configuration read by one shared component, or as its own
small piece of Dagster code?

## Constraints

- Before PR 6, a `DatasetCollection` component read `datasets.yaml`, with probes and dlt
  `rest_api` wrappers in `lib/sources.py`. The README of the time put the aim as "Each dataset
  should cost a config row, not a pipeline."
- Every published path, collection id and column had to stay the same through the change.

## Options

### A: Keep the dataset-collection component

- **Buys:** a new dataset costs one configuration row. It also brought `min_days`, a skip when a
  source was unchanged, probe and stale-output planning, and a raw `row_count_matches_source`
  check on each load.
- **Costs:** the request for each source is hidden behind the component and its wrappers.

### B: Plain assets, one file per source

- **Buys:** each source is one small file of ordinary Dagster code, with its request written out
  and the dlt landing call in plain sight, that anyone who has done the Dagster tutorial can read
  and fix. Lists of ArcGIS layers and Carto tables are one multi-asset each over a YAML list.
- **Costs:** the features listed under option A that came with the component.

## Choice

B, so that a source is ordinary Dagster code anyone who has done the Dagster tutorial can read
and fix.

- A lost because a source written as a configuration row is not ordinary Dagster code with its
  request in plain sight.

Consequences accepted, as PR 6 lists them: `min_days` and the skip when unchanged were dropped,
so every small table is read nightly; the raw `row_count_matches_source` checks were dropped
(shooting victims logs a warning when a year's landed count differs from the service's); the
probe and stale-output planning was dropped, so the refresh reloads every unpartitioned source
nightly. Publishing still writes nothing for unchanged rows.

## Revisit if

- Nightly reads of every source become a burden on the publishers or the project.
- The number of sources grows to where one file each is harder to follow than a list.
