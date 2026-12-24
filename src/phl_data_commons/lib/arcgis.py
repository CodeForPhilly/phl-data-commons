"""Layers a publisher hosts on ArcGIS (FeatureServer layers), listed in a YAML file: one asset per
layer, <publisher>/<name>, all loaded by one multi-asset that can run any subset of them.

A publisher's defs/<publisher>/arcgis.py is one line, layers("<publisher>", <its arcgis_layers.yaml>).
The YAML uses ArcGIS's own words:

    services: https://services.arcgis.com/<org>/arcgis/rest/services   the organization's services URL
    layers:
      - name        our name for it: the asset <publisher>/<name>, rows under raw/<publisher>/<name>/
        service     the FeatureServer's name in the services URL
        layer       the layer id within the service (0 when left out)
        where       an ArcGIS query filter (all rows when left out)
        outFields   the fields to request (all when left out)

lib/carto.py is the same file for Carto: diff the two to see what a new system of this shape needs.
"""

from pathlib import Path

import dagster as dg
import yaml
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline

TYPES = {"esriFieldTypeDouble": "double", "esriFieldTypeSingle": "double", "esriFieldTypeOID": "bigint",
         "esriFieldTypeInteger": "bigint", "esriFieldTypeSmallInteger": "bigint",
         "esriFieldTypeBigInteger": "bigint", "esriFieldTypeDate": "bigint"}  # epoch ms; any other: text


def read(path: Path) -> tuple[dict, dict[str, dict]]:
    """The YAML file, and its layers by our name."""
    config = yaml.safe_load(Path(path).read_text())
    return config, {t["name"]: t for t in config["layers"]}


def url(config: dict, t: dict) -> str:
    return f"{config['services']}/{t['service']}/FeatureServer/{t.get('layer', 0)}"


def get(url: str, **params) -> dict:
    body = requests.get(url, params=params, timeout=120).json()
    if "error" in body:  # ArcGIS reports an error with status 200
        raise RuntimeError(f"{url}: {body['error']}")
    return body


def rows_and_columns(config: dict, t: dict):
    layer_url = url(config, t)
    layer = get(layer_url, f="json")  # the layer's field list types each column, so an empty one still lands
    columns = {NAMES.normalize_identifier(f["name"]): {"data_type": TYPES.get(f["type"], "text")} for f in layer["fields"]}
    columns |= {"geometry": {"data_type": "text"}} if layer.get("geometryType") else {}
    size = min(1000, layer["maxRecordCount"])

    def rows(offset=0):
        while True:  # a page at a time, while ArcGIS says exceededTransferLimit
            page = get(f"{layer_url}/query", where=t.get("where", "1=1"), outFields=t.get("outFields", "*"),
                       f="geojson", outSR=4326, orderByFields=layer["objectIdField"], resultOffset=offset,
                       resultRecordCount=size)
            yield from (feature_row(f) for f in page["features"])
            if not page["features"] or not page.get("properties", {}).get("exceededTransferLimit"):
                return
            offset += size

    return rows(), columns


def layers(publisher: str, path: Path) -> dg.AssetsDefinition:
    """One asset per layer in the YAML file at path, <publisher>/<name>, in group <publisher>."""
    config, tables = read(path)

    @dg.multi_asset(name=f"{publisher}_arcgis", can_subset=True, specs=[
        dg.AssetSpec([publisher, name], group_name=publisher, kinds={"dlt", "parquet"},
                     description=f"Every row of the ArcGIS layer {t['service']}: {url(config, t)}")
        for name, t in tables.items()])
    def load(context: dg.AssetExecutionContext):
        for key in context.selected_asset_keys:
            rows, columns = rows_and_columns(config, tables[key.path[-1]])
            p = pipeline(publisher, key.path[-1])
            p.run(rows, table_name="rows", columns=columns, write_disposition="replace", loader_file_format="parquet")
            yield dg.MaterializeResult(asset_key=key, metadata={"rows": landed(p)})

    return load
