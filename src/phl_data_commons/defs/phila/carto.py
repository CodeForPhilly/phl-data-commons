"""Tables the City publishes on its Carto SQL API, listed in carto_tables.yaml: one asset per
table, phila/<name>, all loaded by one multi-asset that can run any subset of them."""

from pathlib import Path

import dagster as dg
import yaml
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline

CONFIG = yaml.safe_load((Path(__file__).parent / "carto_tables.yaml").read_text())
TABLES = {t.get("name", t["table"]): t for t in CONFIG["tables"]}
TYPES = {"number": "double", "boolean": "bool"}  # any other: text (dates arrive as ISO text)
SKIP = {"the_geom", "the_geom_webmercator", "gdb_geomattr_data"}  # Carto's internals; the shape lands as geometry


def get(sql: str, **params) -> dict:
    body = requests.get(CONFIG["sql_api"], params={"q": sql, **params}, timeout=120).json()
    if "error" in body:
        raise RuntimeError(f"{sql}: {body['error']}")
    return body


def rows_and_columns(t: dict):
    sql = f"SELECT {t.get('columns', '*')} FROM {t['table']}" + (f" WHERE {t['where']}" if "where" in t else "")
    fields = get(f"{sql} LIMIT 0")["fields"]  # the query's field list types each column, so an empty one still lands
    columns = {NAMES.normalize_identifier(n): {"data_type": TYPES.get(f["type"], "text")} for n, f in fields.items() if n not in SKIP}
    columns |= {"geometry": {"data_type": "text"}} if "the_geom" in fields else {}
    size = 1000

    def rows(offset=0):
        while True:  # a page at a time, until a page comes back short
            page = get(f"{sql} ORDER BY cartodb_id LIMIT {size} OFFSET {offset}", format="geojson")
            yield from (feature_row(f, skip=SKIP) for f in page["features"])
            if len(page["features"]) < size:
                return
            offset += size

    return rows(), columns


@dg.multi_asset(specs=[dg.AssetSpec(["phila", name], group_name="phila", kinds={"dlt", "parquet"},
                                    description=f"Every row of the City's Carto table {t['table']}.")
                       for name, t in TABLES.items()], can_subset=True)
def phila_carto(context: dg.AssetExecutionContext):
    for key in context.selected_asset_keys:
        rows, columns = rows_and_columns(TABLES[key.path[-1]])
        load = pipeline("phila", key.path[-1])
        load.run(rows, table_name="rows", columns=columns, write_disposition="replace", loader_file_format="parquet")
        yield dg.MaterializeResult(asset_key=key, metadata={"rows": landed(load)})
