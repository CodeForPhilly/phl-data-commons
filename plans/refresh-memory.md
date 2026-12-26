---
status: in-progress
depends: []
specs:
  - specs/behaviors/nightly-runs.md
issues: []
---

# Plan: Make the refresh fit the run worker, and drain the run queue

## Scope

The first refresh after the year backlog drained (2026-12-26) passed its four load steps and was
killed in its `dbt_build` step by the out-of-memory killer, 40 seconds in, on the 2 vCPU / 4 GiB run
worker. Nothing was published. The owner's rule: no memory increase if better batching can remove
the need; fix the work, not the limit.

In scope:

- The refresh's peak memory bounded by its largest single unit of work, not by the lake: the dbt
  step in batches with a work store for built files, models written straight from their query and
  year by year, DuckDB's memory set, dlt's leftover copies gone, publishing one year's file at a
  time, memory-holding steps one at a time.
- A table with no rows yet reported as not built instead of failing the build.
- The run queue: year schedules that skip a year already in flight, the refresh ahead of year loads,
  and schedules that wake the instance while their runs wait.
- The code server's startup margin (tf, for the owner to apply).

Out of scope: raising `run_worker_memory`; the publish layout, ids and files (unchanged); the other
specs, which `extract-specs-from-readme` writes.

## Implements

- `specs/behaviors/nightly-runs.md`: every rule in it (new).

## Approach

Measured first, under a 4 GiB container limit with `/tmp` as tmpfs (so files there count, as on
Cloud Run), on the full raw rows from the lake (2.87 GB):

- **Before:** the dbt step copied every table's raw rows to `/tmp` at once (2.87 GB) before dbt
  started, on top of what the four loads had left in dlt's pipelines folder (dlt keeps every loaded
  file by default). The container hit 4.0 GiB 57 s into `dbt_build` and was killed. With the raw rows
  and build files on disk instead, dbt alone still died: DuckDB's default memory limit (80% of the
  container) let the dbt process reach 3.6 GiB, dbt-duckdb's external materialization put each
  model's rows into a table in the dbt database first (0.56 GiB for real estate transfers, 1.33 GiB of
  database file by then), and DuckDB's partitioned COPY of a table by year spilled 3.2 GiB to its temp
  directory (also `/tmp`) whatever the settings (`preserve_insertion_order`, the flush threshold).
- **Changes:** `components/staged_dbt.py` plans batches (`plan_batches`) and runs one dbt invocation
  per batch, copying in and removing its inputs, parking its outputs (`lib/work.py`); the shrink check
  and the publish step fetch one table's file and release it; `dbt/macros/materializations/external.sql`
  writes from a view and one year at a time (same rows in the same order; 0.64 GiB and no spill for
  real estate transfers, 73 s against 111 s); `dbt/profiles.yml` and `publish.connect()` set
  `memory_limit`; `lib/land.py` deletes dlt's completed jobs; the publish step drops each year's file
  after putting it; the refresh job runs memory-holding steps one at a time.
- **Queue:** `years_in_flight` in `lib/carto.py`; `dagster/priority` on the refresh job; extra crons
  on every schedule (`YEARS_CRONS`, `REFRESH_CRONS`), re-exported to `tf/schedules.auto.tfvars.json`.
- **tf:** `consolidated_resources.code_server.cpu = "1"`.

## Validation

- [ ] The full refresh (everything but the loads, on the full raw rows) succeeds in a 4 GiB
      container with `/tmp` in memory, and its peak memory and per-step durations are recorded in
      the pull request
- [ ] The 26 live collections come out with the same rows, content hashes and columns as the code
      before the fix produces from the same raw rows
- [ ] The other 50 are published with rows and columns
- [ ] Tests: batches and skipped models, the work store, dlt keeping no copy, one year's file at a
      time, the dbt step end to end (batches, parking, cleanup, a table with no rows), a model not built
      publishing nothing while the catalog still runs, year schedules skipping years in flight, the
      refresh's priority and its one run key a night
- [ ] `uv run ruff check`, `dbt parse`, `uv run pytest`, `uv run dg check defs` and the schedules
      export check pass, locally and in CI

## Risks / unknowns

- **Cloud Run's memory accounting may differ from a container's.** The local proof is a cgroup limit
  with tmpfs; Cloud Run's gVisor sandbox counts `/tmp` the same way, but its overhead is not measured
  here. The margin left under 4 GiB is the guard.
- **More dbt invocations.** About ten per refresh instead of one, each parsing the project again.

## Notes

## Follow-ups
