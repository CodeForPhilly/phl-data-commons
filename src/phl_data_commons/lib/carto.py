"""Tables a publisher serves on a Carto SQL API, listed in a YAML file: one asset per table,
<publisher>/<name>, all loaded by one multi-asset that can run any subset of them.

A publisher's defs/<publisher>/carto.py is one line, tables("<publisher>", <its carto_tables.yaml>).
The YAML uses Carto's own words:

    sql_api: https://<account>.carto.com/api/v2/sql   the account's SQL API
    tables:
      - table       the table's name in Carto
        name        our name for it, when it differs: the asset <publisher>/<name>, rows under raw/<publisher>/<name>/
        columns     the SELECT list (all columns when left out)
        where       a SQL filter (all rows when left out)
        by_year     a date column: load the table one year at a time (below), not whole
        first_year  with by_year: the first year loaded; it also takes every earlier date
        changed     with by_year: a column that says when a row last changed (left out: the count alone)

A table too large to reload whole each night is loaded by year. Its asset has one partition per
year from first_year to this year, and one for rows with no date (config.NULL_YEAR); each partition
replaces only its own raw table, rows_<year>. A nightly schedule, nightly_<name>_years, asks the
table for each year's row count (and newest `changed` value) and reloads the years never loaded or
whose numbers moved, plus the two newest years once a week, but never a year that already has a run
queued or in progress; it ticks again until 4:45 to wake the instance while its runs wait. Its staging model is published one file
per year, and a blocking check, partitions_never_shrink, stops the publish step when a rebuilt year
has fewer rows than the year already published. The published id is the table's name.

lib/arcgis.py is the same file for ArcGIS: diff the two to see what a new system of this shape needs.
"""

import json
from datetime import UTC, datetime
from pathlib import Path

import dagster as dg
import yaml
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib import config as settings
from phl_data_commons.lib import publish
from phl_data_commons.lib import work as built
from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline
from phl_data_commons.lib.store import open_store

TYPES = {"number": "double", "boolean": "bool"}  # any other: text (dates arrive as ISO text)
SKIP = {"the_geom", "the_geom_webmercator", "gdb_geomattr_data"}  # Carto's internals; the shape lands as geometry
NO_DATE = settings.NULL_YEAR  # the partition for rows without a date
BY_YEAR = {"pdc/loads": "by_year"}  # the tag on every asset loaded by year; the refresh job leaves them out
MEMORY = {"pdc/memory": "table"}  # a step that reads one table's built files (defs/schedules.py)


def read(path: Path) -> tuple[dict, dict[str, dict]]:
    """The YAML file, and its tables by our name."""
    config = yaml.safe_load(Path(path).read_text())
    return config, {t.get("name", t["table"]): t for t in config["tables"]}


def get(config: dict, sql: str, **params) -> dict:
    body = requests.get(config["sql_api"], params={"q": sql, **params}, timeout=120).json()
    if "error" in body:
        raise RuntimeError(f"{sql}: {body['error']}")
    return body


def select(t: dict, where: str | None = None) -> str:
    filters = [f for f in (t.get("where"), where) if f]
    return f"SELECT {t.get('columns', '*')} FROM {t['table']}" + (f" WHERE {' AND '.join(filters)}" if filters else "")


def rows_and_columns(config: dict, t: dict, where: str | None = None):
    sql = select(t, where)
    fields = get(config, f"{select(t)} LIMIT 0")["fields"]  # the query's field list types each column, so an empty one still lands
    columns = {NAMES.normalize_identifier(n): {"data_type": TYPES.get(f["type"], "text")} for n, f in fields.items() if n not in SKIP}
    columns |= {"geometry": {"data_type": "text"}} if "the_geom" in fields else {}
    size = 1000

    def rows(offset=0):
        while True:  # a page at a time, until a page comes back short
            page = get(config, f"{sql} ORDER BY cartodb_id LIMIT {size} OFFSET {offset}", format="geojson")
            yield from (feature_row(f, skip=SKIP) for f in page["features"])
            if len(page["features"]) < size:
                return
            offset += size

    return rows(), columns


def years(t: dict) -> list[str]:
    """The partitions of a table loaded by year: first_year to this year, then the rows with no date."""
    return [str(y) for y in range(t["first_year"], datetime.now(UTC).year + 1)] + [NO_DATE]


def year_filter(t: dict, year: str) -> str:
    """The rows of one partition. The first year also takes every earlier date."""
    col = t["by_year"]
    if year == NO_DATE:
        return f"{col} IS NULL"
    end = f"{col} < '{int(year) + 1}-01-01'"
    return end if int(year) == t["first_year"] else f"{col} >= '{year}-01-01' AND {end}"


def counts_by_year(config: dict, t: dict) -> dict[str, dict]:
    """partition -> what the table reports for it now: source_count, its rows, and with `changed`,
    source_changed, the newest value of that column. Years before first_year count in first_year;
    years after this one have no partition yet (the schedule says so in its log)."""
    changed = f", max({t['changed']})::text AS c" if t.get("changed") else ""
    sql = f"SELECT left({t['by_year']}::text, 4) AS y, count(*) AS n{changed} FROM {t['table']}"
    sql += f" WHERE {t['where']}" if t.get("where") else ""
    out: dict[str, dict] = {}
    for r in get(config, f"{sql} GROUP BY 1")["rows"]:
        year = NO_DATE if r["y"] is None else str(max(int(r["y"]), t["first_year"]))
        part = out.setdefault(year, {"source_count": 0} | ({"source_changed": ""} if changed else {}))
        part["source_count"] += r["n"]
        if changed:
            part["source_changed"] = max(part["source_changed"], r["c"] or "")
    return out


# 3:30, then a tick every quarter hour until 4:45: each asks only for years with no run in flight
# whose last load no longer matches the source, so the later ticks usually launch nothing. Not the run
# key, which holds the day: Dagster dedupes a schedule's run key only within one tick, so a year whose
# run failed is asked for again at the next tick. The later ticks also wake the instance while one of
# the schedule's runs still waits in the queue (runs start only while the instance and its daemon are
# up; cloud_scheduler.py wakes it for a schedule whose run is queued).
YEARS_CRONS = ["30,45 3 * * *", "*/15 4 * * *"]

NOT_FINISHED = [dg.DagsterRunStatus.QUEUED, dg.DagsterRunStatus.NOT_STARTED, dg.DagsterRunStatus.STARTING,
                dg.DagsterRunStatus.STARTED, dg.DagsterRunStatus.CANCELING]


def years_in_flight(instance: dg.DagsterInstance, job_name: str) -> set[str]:
    """The years of a load job that already have a run queued or in progress."""
    runs = instance.get_runs(filters=dg.RunsFilter(job_name=job_name, statuses=NOT_FINISHED))
    return {r.tags["dagster/partition"] for r in runs if "dagster/partition" in r.tags}


def by_year(publisher: str, config: dict, name: str, t: dict) -> dict:
    """The asset of a table loaded by year, its job and nightly schedule, and the blocking check on
    its staging model (once the staging model exists)."""
    key = dg.AssetKey([publisher, name])
    partitions = dg.StaticPartitionsDefinition(years(t))

    @dg.asset(key=key, group_name=publisher, kinds={"dlt", "parquet"},
              partitions_def=partitions, tags=BY_YEAR,
              description=f"One year (of {t['by_year']}) of the Carto table {t['table']}: {config['sql_api']}")
    def load(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
        year = context.partition_key
        table = f"rows_{year.lower().strip('_')}"  # each year its own dlt table, so replacing one leaves the rest
        p = pipeline(publisher, name, name=table)
        rows, columns = rows_and_columns(config, t, year_filter(t, year))
        p.run(rows, table_name=table, columns=columns, write_disposition="replace", loader_file_format="parquet")
        source = counts_by_year(config, t).get(year, {"source_count": 0})
        if landed(p, table) != source["source_count"]:
            context.log.warning(f"{year}: landed {landed(p, table)} rows, the service reports {source['source_count']}")
        return dg.MaterializeResult(metadata={"rows": landed(p, table), **source})

    job = dg.define_asset_job(f"load_{name}_years", selection=[key])

    @dg.schedule(name=f"nightly_{name}_years", job=job, cron_schedule=YEARS_CRONS,
                 execution_timezone="America/New_York", default_status=dg.DefaultScheduleStatus.RUNNING)
    def nightly(context: dg.ScheduleEvaluationContext):
        """Reload each year never loaded or whose row count (or newest `changed` value) moved, and the
        two newest years when last loaded a week or more ago."""
        now = context.scheduled_execution_time or datetime.now(UTC)
        counts = counts_by_year(config, t)
        newest = sorted(y for y in counts if y != NO_DATE)[-2:]
        pending = years_in_flight(context.instance, job.name)
        for year, source in sorted(counts.items()):
            if year not in partitions.get_partition_keys():
                context.log.warning(f"{name}: {source['source_count']} rows dated {year}, which has no partition yet")
                continue
            if year in pending:  # a run for it is already queued or running: asking again only lengthens the queue
                context.log.info(f"{name}: {year} already has a run queued or in progress; not asked again")
                continue
            records = context.instance.fetch_materializations(
                dg.AssetRecordsFilter(asset_key=key, asset_partitions=[year]), limit=1).records
            last = records[0] if records else None
            before = {k: v.value for k, v in last.asset_materialization.metadata.items()} if last else {}
            stale = last and (now.timestamp() - last.timestamp) / 86400 >= 7 and year in newest
            if last is None or any(before.get(k) != v for k, v in source.items()) or stale:
                yield dg.RunRequest(partition_key=year, run_key=f"{name}-{year}-{now:%Y-%m-%d}")

    out = {"assets": [load], "jobs": [job], "schedules": [nightly], "asset_checks": []}
    staging = f"stg_{publisher}__{name}"
    if (settings.DBT_DIR / "models" / "staging" / publisher / f"{staging}.sql").exists():

        @dg.asset_check(asset=staging, name="partitions_never_shrink", blocking=True, op_tags=MEMORY,
                        description="No year built has fewer rows than the year already published.")
        def never_shrink(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
            store = open_store(settings.public_url())
            path = next((c for c in store.list(suffix=f"/{name}/collection.json") if c.count("/") == 2), None)
            text = store.read_text(path) if path else None
            published = publish.published_counts(json.loads(text) if text else None, name)
            work = built.Work(built.run_key(context))
            build = work.fetch(staging)  # parked by the dbt step when deployed; None: not built in this run
            try:
                counts = publish.built_counts(build) if build else {}
            finally:
                work.release(staging)
            if build is None and not published:  # nothing landed, nothing published: nothing can shrink
                return dg.AssetCheckResult(passed=True, metadata={"shrunk_years": "none", "built": False})
            shrunk = publish.shrinkage(published, counts)
            return dg.AssetCheckResult(passed=not shrunk, description=publish.shrink_message(name, shrunk) if shrunk else None,
                                       metadata={"shrunk_years": ", ".join(shrunk) or "none"})

        out["asset_checks"].append(never_shrink)
    return out


def tables(publisher: str, path: Path) -> dg.Definitions:
    """One asset per table in the YAML file at path, <publisher>/<name>, in group <publisher>: the
    whole tables in one multi-asset, and each table loaded by year on its own (by_year)."""
    config, tables = read(path)
    whole = {name: t for name, t in tables.items() if "by_year" not in t}
    defs = [dg.Definitions(**by_year(publisher, config, name, t)) for name, t in tables.items() if "by_year" in t]
    if not whole:
        return dg.Definitions.merge(*defs)

    @dg.multi_asset(name=f"{publisher}_carto", can_subset=True, specs=[
        dg.AssetSpec([publisher, name], group_name=publisher, kinds={"dlt", "parquet"},
                     description=f"Every row of the Carto table {t['table']}: {config['sql_api']}")
        for name, t in whole.items()])
    def load(context: dg.AssetExecutionContext):
        for key in context.selected_asset_keys:
            rows, columns = rows_and_columns(config, whole[key.path[-1]])
            p = pipeline(publisher, key.path[-1])
            p.run(rows, table_name="rows", columns=columns, write_disposition="replace", loader_file_format="parquet")
            yield dg.MaterializeResult(asset_key=key, metadata={"rows": landed(p)})

    return dg.Definitions.merge(dg.Definitions(assets=[load]), *defs)
