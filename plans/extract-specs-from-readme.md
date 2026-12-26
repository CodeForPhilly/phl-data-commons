---
status: planned
depends: []
specs:
  - specs/architecture.md
  - specs/published-layout.md
  - specs/behaviors/loading.md
  - specs/deployment.md
issues: []
---

# Plan: Extract the specs from the README

## Scope

The project adopted specops after it was built, so its design is written in the README and in
merged pull request bodies rather than in `specs/`. This plan writes the four specs below from
those sources, so that `specs/` describes what the pipeline does today.

In scope:

- The four spec files listed under Implements, each stating what must be true (rules), not how
  the code does it.
- A one-line link from each rule a decision record shaped to that record.
- `specs/principles.md`, only for project-wide stances the README already states decisively
  (candidates: "each source is one small file of ordinary Dagster code that anyone who has done
  the Dagster tutorial can read and fix"; "the system a table comes from is never part of a
  name"; "descriptions and publishing settings live in one place: dbt's YAML").
- Setting up the spec drift auditor (`.claude/agents/spec-drift-auditor.md` and the
  `/audit-spec-drift` command, from the skill's references) once there are specs to audit.

Out of scope:

- Any change to pipeline behavior. Where the README and the code disagree, record the
  disagreement in an issue; do not settle it in this plan.
- Specs for the dbt models' columns. dbt's YAML is where those live.

## Implements

- `specs/architecture.md` — the three assets every table goes through (loaded, staged,
  published), naming (publisher first, never the source system), the role of dlt, dbt and
  Dagster, dbt's YAML as the one home for descriptions and publishing settings, and the checks
  (dbt tests as asset checks, the missing-geometry check, freshness policies).
- `specs/published-layout.md` — the published layout and versioning: the paths under
  `<topic>/<id>/`, the current file whose URL never changes, dated snapshots written only when
  the rows change (order-independent row hash; a second change on the same day replaces that
  day's snapshot), one file per year for tables published by year, GeoParquet 1.1, the Portolan
  profile and STAC metadata, the two addresses of the bucket, `Cache-Control: no-cache`, the docs
  page, and row-level history tables.
- `specs/behaviors/loading.md` — the loading rules: by-year loads for large logs (partitions, the
  nightly years schedule, the weekly reload of the two newest years), whole loads for tables whose
  records change in place, the ArcGIS unchanged-layer skip, no snapshots for logs loaded by year,
  the rule that a published year never shrinks (the blocking check, the publish step's own
  comparison, the tolerance), and the nightly refresh.
- `specs/deployment.md` — Cloud Run (one service that scales to zero, runs as Job executions),
  Dagster state in a private bucket, schedules fired by Cloud Scheduler, raw rows copied to the
  run's disk for DuckDB, the UI hostname behind Identity-Aware Proxy, the deploy workflow on
  `develop`, and OpenTofu applied by a person.

## Approach

1. Write each spec from the README section that covers it, checked against the merged pull
   requests and the code. State rules declaratively; leave file paths and function names out
   unless they are the contract (published paths are).
2. Link each governed rule to its decision record in one line. Decisions:
   [0001 state in a bucket](../specs/decisions/0001-dagster-state-in-a-bucket.md),
   [0002 Cloud Scheduler](../specs/decisions/0002-schedules-fired-by-cloud-scheduler.md),
   [0003 one service](../specs/decisions/0003-one-service-scaled-to-zero.md),
   [0004 raw rows on disk](../specs/decisions/0004-duckdb-reads-raw-rows-from-local-disk.md),
   [0005 domain mapping](../specs/decisions/0005-ui-hostname-is-a-domain-mapping-behind-iap.md),
   [0006 yearly logs](../specs/decisions/0006-yearly-logs-keep-no-snapshots-and-never-shrink.md),
   [0007 plain assets](../specs/decisions/0007-plain-assets-per-source.md),
   [0008 by year or whole](../specs/decisions/0008-large-tables-load-by-year-or-whole.md).
   Records 0001 to 0008 have `governs: []` because no spec existed when they were written, and
   accepted records are frozen; the link runs from each spec to the record.
3. Trim the README to what a reader needs to use the data and run the project, pointing to the
   specs for the rules. Keep the README's queries and how-to sections.
4. Set up the spec drift auditor and run it once against the new specs.

## Validation

- [ ] The four spec files exist and each rule in them matches the README, the pull requests and
      the code as of the commit the plan closes on.
- [ ] Every rule that one of records 0001 to 0008 shaped links to that record in one line.
- [ ] `.agents/skills/specops/scripts/specops decisions` reports no warnings.
- [ ] The README points to `specs/` for the rules and no longer holds a second copy of them.
- [ ] The spec drift auditor has run once, and each finding is fixed or filed as an issue.
- [ ] No file under `src/`, `dbt/`, `deploy/`, `tf/` or the build files changed.

## Risks / unknowns

- **README and code may disagree.** The README was written alongside the code but not checked
  against it by a tool. Each disagreement is a finding to file, not to settle silently.
- **Reasons not recorded.** Several decision records say "reason not recorded". If a maintainer
  can supply a reason, it goes in a new record that supersedes the old one, not as an edit.

## Notes

## Follow-ups
