"""Two reusable dlt sources, both built on dlt's generic rest_api source, and their probes.

- arcgis_layer: one ArcGIS FeatureServer layer (or table), paged with resultOffset /
  resultRecordCount, as GeoJSON in WGS84.
- carto_table: one table on a Carto SQL API, paged with LIMIT/OFFSET inside the SQL, as GeoJSON.

Each feature becomes one row: its properties as columns, its geometry as GeoJSON text in a
column named `geometry` (dbt turns that into a GEOMETRY). Column types come from the service's
own field list, so a column that is empty in every row still lands.

The probes read what the service reports now (last edit time, row count, rows per year) without
downloading rows; the schedule compares that with the last load to decide what is due.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from dataclasses import dataclass, field
from datetime import UTC
from typing import Any

from dlt.common.normalizers.naming.snake_case import NamingConvention
from dlt.sources.helpers import requests
from dlt.sources.helpers.rest_client.paginators import BasePaginator, OffsetPaginator
from dlt.sources.rest_api import rest_api_source

from .config import NULL_YEAR, Dataset

CARTO_SQL = "https://phl.carto.com/api/v2/sql"
PAGE_SIZE = 1000  # well under ArcGIS Online's usual 2000; one request at a time
TIMEOUT = 120
NAMING = NamingConvention()

# ArcGIS field types -> dlt data types. Dates arrive as epoch milliseconds.
ESRI_TYPES = {
    "esriFieldTypeOID": "bigint",
    "esriFieldTypeInteger": "bigint",
    "esriFieldTypeSmallInteger": "bigint",
    "esriFieldTypeBigInteger": "bigint",
    "esriFieldTypeDouble": "double",
    "esriFieldTypeSingle": "double",
    "esriFieldTypeString": "text",
    "esriFieldTypeGUID": "text",
    "esriFieldTypeGlobalID": "text",
    "esriFieldTypeDate": "bigint",
    "esriFieldTypeDateOnly": "text",
    "esriFieldTypeTimeOnly": "text",
    "esriFieldTypeTimestampOffset": "text",
}
# Carto (PostgreSQL) field types -> dlt data types.
CARTO_TYPES = {"number": "double", "string": "text", "boolean": "bool", "date": "text"}
# Columns that never land: the geometry goes to `geometry`, the rest are service internals.
CARTO_SKIP = {"the_geom", "the_geom_webmercator", "gdb_geomattr_data"}


@dataclass
class Field:
    name: str  # the column name as dlt writes it (snake_case)
    source_name: str
    source_type: str
    alias: str = ""
    description: str = ""


@dataclass
class Probe:
    """What a service reports now. `version` changes whenever the rows may have changed."""

    count: int
    edited: str | None  # ISO time of the last data edit, or None when the source has none
    years: dict[str, int] = field(default_factory=dict)  # yearly datasets: rows per year
    fields: list[Field] = field(default_factory=list)
    object_id_field: str | None = None
    max_record_count: int | None = None

    @property
    def version(self) -> str:
        return f"{self.edited or 'none'}:{self.count}"


def _get(url: str, **params) -> dict:
    resp = requests.get(url, params=params, timeout=TIMEOUT)
    resp.raise_for_status()
    body = resp.json()
    if isinstance(body, dict) and "error" in body:
        raise RuntimeError(f"{url}: {body['error']}")
    return body


def _iso_ms(ms: int | None) -> str | None:
    from datetime import datetime

    return None if ms is None else datetime.fromtimestamp(ms / 1000, UTC).isoformat(timespec="seconds")


def _feature_row(feature: dict) -> dict:
    # Normalize names here, with the same rule as the column hints: dlt alone would keep a
    # double underscore (ArcGIS's Shape__Area) that the hint spells shape_area.
    row = {NAMING.normalize_identifier(k): v for k, v in (feature.get("properties") or {}).items()
           if k not in CARTO_SKIP}
    geom = feature.get("geometry")
    row["geometry"] = json.dumps(geom, separators=(",", ":")) if geom else None
    return row


def _columns(fields: Iterable[Field], types: dict[str, str], spatial: bool) -> dict[str, dict[str, Any]]:
    cols = {f.name: {"data_type": types.get(f.source_type, "text"), "nullable": True} for f in fields}
    if spatial:
        cols["geometry"] = {"data_type": "text", "nullable": True}
    return cols


# --- ArcGIS -----------------------------------------------------------------------------------


class ArcgisPaginator(OffsetPaginator):
    """resultOffset/resultRecordCount paging that stops when exceededTransferLimit is absent or
    false. ArcGIS leaves the flag out of the last page, which dlt would otherwise treat as an
    error."""

    def __init__(self, limit: int = PAGE_SIZE) -> None:
        super().__init__(limit=limit, offset_param="resultOffset", limit_param="resultRecordCount",
                         has_more_path="properties.exceededTransferLimit", total_path=None,
                         stop_after_empty_page=True)

    def _handle_missing_has_more(self, response_json: dict) -> None:
        return None  # a missing flag means no more pages


def arcgis_probe(url: str) -> Probe:
    meta = _get(url, f="json")
    count = _get(f"{url}/query", where="1=1", returnCountOnly="true", f="json")["count"]
    fields = [
        Field(name=NAMING.normalize_identifier(f["name"]), source_name=f["name"], source_type=f["type"],
              alias=f.get("alias") or "", description=_field_description(f))
        for f in meta.get("fields", []) if f["type"] != "esriFieldTypeGeometry"
    ]
    edited = (meta.get("editingInfo") or {}).get("dataLastEditDate")
    return Probe(count=count, edited=_iso_ms(edited), fields=fields,
                 object_id_field=meta.get("objectIdField"), max_record_count=meta.get("maxRecordCount"))


def _field_description(f: dict) -> str:
    """ArcGIS keeps an optional field description as a JSON string with a `value` key."""
    raw = f.get("description")
    if not raw:
        return ""
    try:
        return (json.loads(raw).get("value") or "").strip()
    except (ValueError, AttributeError):
        return str(raw).strip()


def arcgis_layer(dataset: Dataset, probe: Probe, table_name: str = "rows", where: str = "1=1"):
    """A dlt source with one resource: every row of one ArcGIS layer."""
    page = min(PAGE_SIZE, probe.max_record_count or PAGE_SIZE)
    params = {"where": where, "outFields": "*", "f": "geojson", "outSR": 4326, "returnGeometry": "true"}
    if probe.object_id_field:
        params["orderByFields"] = probe.object_id_field  # stable paging
    return rest_api_source(
        {
            "client": {"base_url": dataset.url.rstrip("/") + "/"},
            "resources": [
                {
                    "name": table_name,
                    "endpoint": {"path": "query", "params": params, "data_selector": "features",
                                 "paginator": ArcgisPaginator(limit=page)},
                    "write_disposition": "replace",
                    "columns": _columns(probe.fields, ESRI_TYPES, dataset.spatial),
                    "processing_steps": [{"map": _feature_row}],
                }
            ],
        },
        name=dataset.id,
    )


# --- Carto ------------------------------------------------------------------------------------


class CartoPaginator(BasePaginator):
    """LIMIT/OFFSET paging for a Carto SQL API query: Carto takes both inside the SQL text."""

    def __init__(self, sql: str, order_by: str = "cartodb_id", limit: int = PAGE_SIZE) -> None:
        super().__init__()
        self.sql, self.order_by, self.limit, self.offset = sql, order_by, limit, 0

    def _q(self) -> str:
        return f"{self.sql} ORDER BY {self.order_by} LIMIT {self.limit} OFFSET {self.offset}"

    def init_request(self, request) -> None:
        request.params = {**(request.params or {}), "q": self._q(), "format": "geojson"}

    def update_state(self, response, data=None) -> None:
        if not data or len(data) < self.limit:
            self._has_next_page = False
        self.offset += self.limit

    def update_request(self, request) -> None:
        request.params["q"] = self._q()


def year_filter(date_col: str, year: str) -> str:
    """SQL condition for one partition. Works for date, timestamp and ISO-date text columns."""
    if year == NULL_YEAR:
        return f"{date_col} IS NULL"
    return f"{date_col} >= '{year}-01-01' AND {date_col} < '{int(year) + 1}-01-01'"


def _carto_rows(sql: str) -> list[dict]:
    return _get(CARTO_SQL, q=sql)["rows"]


def carto_probe(dataset: Dataset) -> Probe:
    t = dataset.table
    meta = _get(CARTO_SQL, q=f"SELECT * FROM {t} LIMIT 0")["fields"]
    fields = [Field(name=NAMING.normalize_identifier(n), source_name=n, source_type=v["type"])
              for n, v in meta.items() if n not in CARTO_SKIP]
    count = _carto_rows(f"SELECT count(*) AS n FROM {t}")[0]["n"]
    edited = None
    if dataset.edit_col:
        edited = _carto_rows(f"SELECT max({dataset.edit_col})::text AS m FROM {t}")[0]["m"]
    years: dict[str, int] = {}
    if dataset.yearly:
        c = dataset.date_col
        for r in _carto_rows(f"SELECT left({c}::text, 4) AS y, count(*) AS n FROM {t} GROUP BY 1"):
            years[r["y"] or NULL_YEAR] = r["n"]
    return Probe(count=count, edited=edited, years=years, fields=fields)


def carto_table(dataset: Dataset, probe: Probe, table_name: str = "rows", where: str | None = None):
    """A dlt source with one resource: the rows of one Carto table (optionally one year)."""
    sql = f"SELECT * FROM {dataset.table}" + (f" WHERE {where}" if where else "")
    return rest_api_source(
        {
            "client": {"base_url": CARTO_SQL},
            "resources": [
                {
                    "name": table_name,
                    "endpoint": {"path": "", "data_selector": "features", "paginator": CartoPaginator(sql, limit=PAGE_SIZE)},
                    "write_disposition": "replace",
                    "columns": _columns(probe.fields, CARTO_TYPES, dataset.spatial),
                    "processing_steps": [{"map": _feature_row}],
                }
            ],
        },
        name=dataset.id,
    )


# --- dispatch ---------------------------------------------------------------------------------


def probe(dataset: Dataset) -> Probe:
    return arcgis_probe(dataset.url) if dataset.source == "arcgis" else carto_probe(dataset)


def source_for(dataset: Dataset, probe_: Probe, partition: str | None = None):
    """The dlt source for a dataset, or for one year of a yearly dataset."""
    if partition is None:
        table, where = "rows", None
    else:
        table, where = f"rows_{partition.lower().strip('_')}", year_filter(dataset.date_col, partition)
    if dataset.source == "arcgis":
        if partition is not None:
            raise NotImplementedError(f"{dataset.id}: yearly partitions are implemented for Carto sources only")
        return arcgis_layer(dataset, probe_, table_name=table, where=where or "1=1")
    return carto_table(dataset, probe_, table_name=table, where=where)


def partition_count(dataset: Dataset, probe_: Probe, partition: str | None) -> int:
    """How many rows the service says one load should bring."""
    if partition is None:
        return probe_.count
    return probe_.years.get(partition, 0)

