"""Tables a publisher serves on a Carto SQL API, listed in a YAML file: one asset per table,
<publisher>/<name>, all loaded by one multi-asset that can run any subset of them.

A publisher's defs/<publisher>/carto.py is one line, tables("<publisher>", <its carto_tables.yaml>).
The YAML uses Carto's own words:

    sql_api: https://<account>.carto.com/api/v2/sql   the account's SQL API
    tables:
      - table     the table's name in Carto
        name      our name for it, when it differs: the asset <publisher>/<name>, rows under raw/<publisher>/<name>/
        columns   the SELECT list (all columns when left out)
        where     a SQL filter (all rows when left out)

lib/arcgis.py is the same file for ArcGIS: diff the two to see what a new system of this shape needs.
"""

from pathlib import Path

import dagster as dg
import yaml
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline

TYPES = {"number": "double", "boolean": "bool"}  # any other: text (dates arrive as ISO text)
SKIP = {"the_geom", "the_geom_webmercator", "gdb_geomattr_data"}  # Carto's internals; the shape lands as geometry


def read(path: Path) -> tuple[dict, dict[str, dict]]:
    """The YAML file, and its tables by our name."""
    config = yaml.safe_load(Path(path).read_text())
    return config, {t.get("name", t["table"]): t for t in config["tables"]}


def get(config: dict, sql: str, **params) -> dict:
    body = requests.get(config["sql_api"], params={"q": sql, **params}, timeout=120).json()
    if "error" in body:
        raise RuntimeError(f"{sql}: {body['error']}")
    return body


def rows_and_columns(config: dict, t: dict):
    sql = f"SELECT {t.get('columns', '*')} FROM {t['table']}" + (f" WHERE {t['where']}" if "where" in t else "")
    fields = get(config, f"{sql} LIMIT 0")["fields"]  # the query's field list types each column, so an empty one still lands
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


def tables(publisher: str, path: Path) -> dg.AssetsDefinition:
    """One asset per table in the YAML file at path, <publisher>/<name>, in group <publisher>."""
    config, tables = read(path)

    @dg.multi_asset(name=f"{publisher}_carto", can_subset=True, specs=[
        dg.AssetSpec([publisher, name], group_name=publisher, kinds={"dlt", "parquet"},
                     description=f"Every row of the Carto table {t['table']}: {config['sql_api']}")
        for name, t in tables.items()])
    def load(context: dg.AssetExecutionContext):
        for key in context.selected_asset_keys:
            rows, columns = rows_and_columns(config, tables[key.path[-1]])
            p = pipeline(publisher, key.path[-1])
            p.run(rows, table_name="rows", columns=columns, write_disposition="replace", loader_file_format="parquet")
            yield dg.MaterializeResult(asset_key=key, metadata={"rows": landed(p)})

    return load
