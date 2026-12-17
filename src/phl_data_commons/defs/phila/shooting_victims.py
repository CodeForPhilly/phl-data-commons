"""Shooting victims, from the City's Carto table shootings, loaded one year at a time.

The table is a log: a closed year only gains late records, the current year grows. Each year is a
partition of phila/shooting_victims, and a nightly schedule reloads the years whose row count
changed, plus the two newest years each week. A blocking check stops the publish step when a
rebuilt year has fewer rows than the year already published.
"""

import json
from datetime import UTC, datetime

import dagster as dg
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib import config, publish
from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline
from phl_data_commons.lib.store import open_store

SQL_API = "https://phl.carto.com/api/v2/sql"
SKIP = {"the_geom", "the_geom_webmercator", "gdb_geomattr_data"}  # Carto's internals; the shape lands as geometry

NO_DATE = config.NULL_YEAR  # the partition for rows without a date
YEARS = dg.StaticPartitionsDefinition([str(y) for y in range(2015, datetime.now(UTC).year + 1)] + [NO_DATE])
KEY = dg.AssetKey(["phila", "shooting_victims"])
STAGING = "stg_phila__shooting_victims"
PUBLISHED = "public_safety/shooting_victims/collection.json"


def get(sql: str, **params) -> dict:
    return requests.get(SQL_API, params={"q": sql, **params}, timeout=120).json()


def counts_by_year() -> dict[str, int]:
    rows = get("SELECT left(date_::text, 4) AS y, count(*) AS n FROM shootings GROUP BY 1")["rows"]
    return {r["y"] or NO_DATE: r["n"] for r in rows}


def rows(year: str, offset=0, size=1000):
    where = "date_ IS NULL" if year == NO_DATE else f"date_ >= '{year}-01-01' AND date_ < '{int(year) + 1}-01-01'"
    while True:  # a page at a time, until a page comes back short
        page = get(f"SELECT * FROM shootings WHERE {where} ORDER BY cartodb_id LIMIT {size} OFFSET {offset}",
                   format="geojson")["features"]
        yield from (feature_row(f, skip=SKIP) for f in page)
        if len(page) < size:
            return
        offset += size


@dg.asset(key=KEY, group_name="phila", kinds={"dlt", "parquet"}, partitions_def=YEARS)
def shooting_victims(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """One year of shooting victims (people shot, fatal or not), as the Police Department reports them."""
    year = context.partition_key
    table = f"rows_{year.lower().strip('_')}"  # each year its own dlt table, so replacing one leaves the rest
    load = pipeline("phila", "shooting_victims", name=table)
    fields = get("SELECT * FROM shootings LIMIT 0")["fields"]  # the field list types each column
    columns = {NAMES.normalize_identifier(n): {"data_type": "double" if f["type"] == "number" else "text"}
               for n, f in fields.items() if n not in SKIP}
    load.run(rows(year), table_name=table, columns={**columns, "geometry": {"data_type": "text"}},
             write_disposition="replace", loader_file_format="parquet")
    expected = counts_by_year().get(year, 0)
    if landed(load, table) != expected:
        context.log.warning(f"{year}: landed {landed(load, table)} rows, the service reports {expected}")
    return dg.MaterializeResult(metadata={"rows": landed(load, table), "source_count": expected})


@dg.asset_check(asset=STAGING, blocking=True, description="No year built has fewer rows than the year already published.")
def partitions_never_shrink() -> dg.AssetCheckResult:
    text = open_store(config.public_url()).read_text(PUBLISHED)
    published = publish.published_counts(json.loads(text) if text else None, "shooting_victims")
    shrunk = publish.shrinkage(published, publish.built_counts(config.build_root() / STAGING))
    return dg.AssetCheckResult(passed=not shrunk, description=publish.shrink_message("shooting_victims", shrunk) if shrunk else None,
                               metadata={"shrunk_years": ", ".join(shrunk) or "none"})


load_years = dg.define_asset_job("load_shooting_victims_years", selection=[KEY], partitions_def=YEARS)


@dg.schedule(name="nightly_shooting_victims_years", job=load_years, cron_schedule="30 3 * * *",
             execution_timezone="America/New_York", default_status=dg.DefaultScheduleStatus.RUNNING)
def nightly_shooting_victims_years(context: dg.ScheduleEvaluationContext):
    """Reload each year never loaded or whose row count changed, and the two newest years when last
    loaded a week or more ago (the table reports no edit time)."""
    now = context.scheduled_execution_time or datetime.now(UTC)
    counts = counts_by_year()
    newest = sorted(y for y in counts if y != NO_DATE)[-2:]
    for year, count in sorted(counts.items()):
        if year not in YEARS.get_partition_keys():
            continue
        records = context.instance.fetch_materializations(
            dg.AssetRecordsFilter(asset_key=KEY, asset_partitions=[year]), limit=1).records
        last = records[0] if records else None
        stale = last and (now.timestamp() - last.timestamp) / 86400 >= 7 and year in newest
        if last is None or last.asset_materialization.metadata["source_count"].value != count or stale:
            yield dg.RunRequest(partition_key=year, run_key=f"shooting_victims-{year}-{now:%Y-%m-%d}")
