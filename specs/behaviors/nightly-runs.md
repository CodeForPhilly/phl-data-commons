# Nightly runs: memory and the run queue

What must hold for the nightly runs (the year loads at 3:30 and the refresh at 4:00, Eastern) to
fit the run worker and to start at all. The rest of the loading rules are still in the README,
until `plans/extract-specs-from-readme.md` writes them into `specs/behaviors/loading.md` and
`specs/deployment.md`.

## Memory

A run worker is a Cloud Run Job execution with a fixed memory limit (`run_worker_memory`, 4 GiB),
and its `/tmp` is part of that memory. Every file a run writes to `/tmp` (`$PDC_DATA_ROOT`) counts
against the same limit as the processes.

- **A refresh needs memory for one unit of work, not for the lake.** A unit is one dbt batch (below)
  or one table's publish or shrink check. The memory a run needs must not grow with the number of
  tables or the years of history, only with the largest single table or year. Not by raising
  `run_worker_memory`, because the size of the lake grows every night and the limit would have to
  follow it; the owner's rule (2026-12-26) is to fix the work, not the limit.
- **The dbt step builds in batches.** Staging models go in batches of at most 256 MiB of raw rows
  (`BATCH_BYTES`); a table larger than that is a batch on its own. Every other model (marts, history)
  goes in a last batch. Before a batch the step copies in only what the batch reads: the raw rows of
  its staging models, the published snapshots of its history models, the built files of the models it
  is built from. After the batch it removes those copies.
- **Built files wait in a work store, not in `/tmp`.** After each batch the step parks the batch's
  built files in the work store and drops the local copy. A later step (a shrink check, a publish)
  fetches one table's file, reads it and drops it; a publish that succeeds deletes the parked file.
  Deployed, the work store is `pdc-work/<root run id>/` in the deployment's logs bucket, which deletes
  anything left after 30 days; a re-execution of a failed step shares its root run id and finds the
  files. With no work store (a laptop), built files stay where dbt writes them. Not in the public
  bucket, because every object there is public. Not by having DuckDB read and write Cloud Storage
  itself, because that needs HMAC keys, which this project does not mint.
- **A model is written straight from its query.** dbt's external materialization writes each model
  to its file from a view, not from a table built first in the dbt database (which is in `/tmp`).
  A model partitioned by year is written one year at a time. Not DuckDB's single partitioned COPY,
  because it holds every partition's rows before writing: for real estate transfers it spilled
  3.2 GiB to its temp directory, which is also `/tmp`.
- **DuckDB's memory is set, not left to its default.** dbt's DuckDB and the publish step's each get
  `memory_limit` = `PDC_DUCKDB_MEMORY_LIMIT` (1 GB), and dbt runs one thread. Not DuckDB's default
  (80% of the container), because it leaves nothing for the files in `/tmp`.
- **dlt keeps no second copy.** Loading deletes dlt's completed load jobs, so a load leaves its rows
  only in the raw root, not also in dlt's pipelines folder under `/tmp`.
- **Publishing a table by year holds one year's file at a time.** Each year's file is put and then
  removed from the publish step's work folder before the next is written.
- **Vector tiles are fed a chunk of rows at a time.** tippecanoe reads the rows as GeoJSON on its
  standard input, 50,000 rows at a time, the same text in the same order as one file. Not one
  GeoJSON file of the whole table, because it is several times the table's Parquet size (1.3 GB for
  the OPA properties) and its folder is `/tmp`.
- **One memory-holding step at a time.** In the refresh job, the steps that hold a table's files
  (tagged `pdc/memory: table`: the dbt steps, the shrink checks, the publishes) run one at a time; at
  most two steps of any kind run at once.

## A table with no rows yet

A staging model whose table has no rows landed (a table loaded by year before its first year is in)
is not built, and neither is anything built from it. The dbt step reports it as materialized with
`pdc/not_built` saying why, and its publish step publishes nothing and says so. The rest of the
refresh, the catalog and the docs page included, runs as usual; the docs page leaves the model out of
its check for column types. Not a failed model, because one failed model stopped every publish in
the run, the catalog and the docs page with it.

## The run queue

Runs wait in Dagster's queue (two at a time) and start only while the on-demand instance, which
carries the daemon, is up. It scales to zero about 15 minutes after the last request.

- **A year is asked for once while its run waits.** A year schedule does not ask for a year that
  already has a run queued or in progress, nor for one whose last load still matches the source. A
  year whose run failed has neither, so the schedule's next tick asks for it again. A year not loaded
  yet is asked for again the next night only if no run for it is waiting.
- **One refresh a night.** The night's first refresh tick launches the refresh, tagged
  `pdc/refresh_day` with the night's date (Eastern); every later tick that night finds a refresh run
  with that tag, in any status, and skips, naming it. A failed refresh is not launched again by the
  later ticks: re-run it by hand. Not the run key alone, because Dagster dedupes a schedule's run key
  only within one tick (a retried tick), not across the night's ticks: on the first night with the
  extra ticks, each of the 8 launched a full refresh. Not a retry of a failed refresh by the later
  ticks, because a refresh takes an hour or more and a failure that repeats would take the night's
  queue with it. A refresh launched by hand has no `pdc/refresh_day` tag and does not stop the
  night's.
- **The refresh goes first.** The refresh job has `dagster/priority` 10; year loads have the
  default, 0.
- **The schedules wake the instance while their runs wait.** Each schedule ticks again through the
  night (the year schedules every quarter hour to 4:45, the refresh every quarter hour to 5:45). A
  later tick launches nothing it has already launched that night (above), and the schedule tick
  wakes the instance when one of the schedule's runs is still queued, even when the tick itself
  skipped (`cloud_scheduler.py`). Not the module's
  `wake_schedules`, because they wake the instance whether anything waits or not, and the module's
  plan fails while the wake Job they need does not exist yet (its image is read from what runs).

## The code server's start

The code server gets 1 vCPU of the instance (`consolidated_resources`). Not the module's 0.5 vCPU,
because loading the definitions took 14 to 23 seconds there and the startup probe gave up at about
22 seconds on four deploys in three days; the probe itself is set in the module.
