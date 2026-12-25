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

A layer is refetched only when it changed. ArcGIS says when a layer last changed (its data or its
fields) in the layer's editingInfo.lastEditDate; each load records it, and the next load that finds
the same value, with the rows still in the raw root, records the asset again without requesting a
row. A layer that does not say is refetched on every load.

lib/carto.py is the same file for Carto: diff the two to see what a new system of this shape needs.
"""

from pathlib import Path

import dagster as dg
import yaml
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.config import raw_url
from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline
from phl_data_commons.lib.store import open_store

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


def last_edit(layer: dict) -> int | None:
    """When the layer last changed, its data or its fields (epoch ms); None when it does not say."""
    return (layer.get("editingInfo") or {}).get("lastEditDate")


def unchanged(context: dg.AssetExecutionContext, publisher: str, key: dg.AssetKey, edited: int | None) -> dict | None:
    """The last load's metadata, when it found the layer as it is now and its rows are still in the raw root."""
    if edited is None:
        return None
    record = context.instance.get_latest_materialization_event(key)
    meta = record.asset_materialization.metadata if record and record.asset_materialization else {}
    if "last_edit" not in meta or meta["last_edit"].value != edited:
        return None
    if not open_store(raw_url()).list(f"{publisher}/{key.path[-1]}/rows/", ".parquet"):
        return None
    return {k: v.value for k, v in meta.items()}


def rows_and_columns(config: dict, t: dict, layer: dict):
    """The layer's rows, a page at a time, and its columns typed from layer, its f=json description
    (the field list types each column, so an empty one still lands)."""
    layer_url = url(config, t)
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
            t = tables[key.path[-1]]
            layer = get(url(config, t), f="json")
            edited = last_edit(layer)
            version = dg.DataVersion(str(edited)) if edited else None
            if before := unchanged(context, publisher, key, edited):
                context.log.info(f"{key.to_user_string()}: unchanged since {edited} (editingInfo.lastEditDate); not refetched")
                yield dg.MaterializeResult(asset_key=key, data_version=version, metadata={
                    "rows": before.get("rows", 0), "last_edit": edited, "refetched": False})
                continue
            rows, columns = rows_and_columns(config, t, layer)
            p = pipeline(publisher, key.path[-1])
            p.run(rows, table_name="rows", columns=columns, write_disposition="replace", loader_file_format="parquet")
            meta = {"rows": landed(p), "refetched": True} | ({"last_edit": edited} if edited else {})
            yield dg.MaterializeResult(asset_key=key, data_version=version, metadata=meta)

    return load
