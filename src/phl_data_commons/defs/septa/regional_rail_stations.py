import dagster as dg
from dlt.sources.helpers import requests  # requests with retries; raises on an HTTP error

from phl_data_commons.lib.land import NAMES, feature_row, landed, pipeline

URL = "https://services2.arcgis.com/9U43PSoL47wawX5S/arcgis/rest/services/SEPTA_-_Regional_Rail_Stations/FeatureServer/0"
TYPES = {"esriFieldTypeDouble": "double", "esriFieldTypeSingle": "double", "esriFieldTypeOID": "bigint",
         "esriFieldTypeInteger": "bigint", "esriFieldTypeSmallInteger": "bigint"}  # any other: text


def rows(offset=0, size=1000):
    while True:  # a page at a time, while ArcGIS says exceededTransferLimit
        page = requests.get(f"{URL}/query", timeout=120, params={
            "where": "1=1", "outFields": "*", "f": "geojson", "outSR": 4326, "orderByFields": "FID",
            "resultOffset": offset, "resultRecordCount": size}).json()
        yield from (feature_row(f) for f in page["features"])
        if not page["features"] or not page.get("properties", {}).get("exceededTransferLimit"):
            return
        offset += size


@dg.asset(key=["septa", "regional_rail_stations"], group_name="septa", kinds={"dlt", "parquet"})
def regional_rail_stations() -> dg.MaterializeResult:
    """Every SEPTA Regional Rail station, from the layer SEPTA hosts in its own ArcGIS organization."""
    fields = requests.get(URL, params={"f": "json"}, timeout=120).json()["fields"]
    columns = {NAMES.normalize_identifier(f["name"]): {"data_type": TYPES.get(f["type"], "text")} for f in fields}
    load = pipeline("septa", "regional_rail_stations")
    load.run(rows(), table_name="rows", columns={**columns, "geometry": {"data_type": "text"}},
             write_disposition="replace", loader_file_format="parquet")
    return dg.MaterializeResult(metadata={"rows": landed(load)})
