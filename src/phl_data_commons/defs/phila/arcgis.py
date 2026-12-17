"""Layers the City hosts in its ArcGIS Online organization, listed in arcgis_layers.yaml: one asset
per layer, phila/<name>, all loaded by one multi-asset that can run any subset of them."""

from pathlib import Path

import dagster as dg
import yaml
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline

CONFIG = yaml.safe_load((Path(__file__).parent / "arcgis_layers.yaml").read_text())
TABLES = {t["name"]: t for t in CONFIG["layers"]}
TYPES = {"esriFieldTypeDouble": "double", "esriFieldTypeSingle": "double", "esriFieldTypeOID": "bigint",
         "esriFieldTypeInteger": "bigint", "esriFieldTypeSmallInteger": "bigint",
         "esriFieldTypeBigInteger": "bigint", "esriFieldTypeDate": "bigint"}  # epoch ms; any other: text


def get(url: str, **params) -> dict:
    body = requests.get(url, params=params, timeout=120).json()
    if "error" in body:  # ArcGIS reports an error with status 200
        raise RuntimeError(f"{url}: {body['error']}")
    return body


def rows_and_columns(t: dict):
    url = f"{CONFIG['services']}/{t['service']}/FeatureServer/{t.get('layer', 0)}"
    layer = get(url, f="json")  # the layer's field list types each column, so an empty one still lands
    columns = {NAMES.normalize_identifier(f["name"]): {"data_type": TYPES.get(f["type"], "text")} for f in layer["fields"]}
    columns |= {"geometry": {"data_type": "text"}} if layer.get("geometryType") else {}
    size = min(1000, layer["maxRecordCount"])

    def rows(offset=0):
        while True:  # a page at a time, while ArcGIS says exceededTransferLimit
            page = get(f"{url}/query", where=t.get("where", "1=1"), outFields=t.get("outFields", "*"), f="geojson",
                       outSR=4326, orderByFields=layer["objectIdField"], resultOffset=offset, resultRecordCount=size)
            yield from (feature_row(f) for f in page["features"])
            if not page["features"] or not page.get("properties", {}).get("exceededTransferLimit"):
                return
            offset += size

    return rows(), columns


@dg.multi_asset(specs=[dg.AssetSpec(["phila", name], group_name="phila", kinds={"dlt", "parquet"},
                                    description=f"Every row of the City's ArcGIS layer {t['service']}.")
                       for name, t in TABLES.items()], can_subset=True)
def phila_arcgis(context: dg.AssetExecutionContext):
    for key in context.selected_asset_keys:
        rows, columns = rows_and_columns(TABLES[key.path[-1]])
        load = pipeline("phila", key.path[-1])
        load.run(rows, table_name="rows", columns=columns, write_disposition="replace", loader_file_format="parquet")
        yield dg.MaterializeResult(asset_key=key, metadata={"rows": landed(load)})
