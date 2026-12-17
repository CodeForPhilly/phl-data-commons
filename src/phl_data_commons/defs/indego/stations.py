import dagster as dg
import requests

from phl_data_commons.lib.land import pipeline

URL = "https://www.rideindego.com/stations/json/"  # redirects to Indego's live station feed


@dg.asset(key=["indego", "stations"], group_name="indego", kinds={"dlt", "parquet"})
def stations() -> dg.MaterializeResult:
    """Every Indego bike share station, with its docks and the bikes available when loaded.

    Indego publishes the station list as GeoJSON, live; availability is as of the nightly load.
    Listed on Open Data Philly as "Indego Bike Share Stations".
    """
    resp = requests.get(URL, timeout=60)
    resp.raise_for_status()
    rows = [
        # nested lists (the bikes at each dock, a coordinate pair) stay behind; latitude and
        # longitude are also plain properties
        {k: v for k, v in feature["properties"].items() if not isinstance(v, list | dict)}
        for feature in resp.json()["features"]
    ]
    load = pipeline("indego", "stations")
    load.run(rows, table_name="rows", write_disposition="replace", loader_file_format="parquet")
    return dg.MaterializeResult(metadata={"rows": len(rows)})
