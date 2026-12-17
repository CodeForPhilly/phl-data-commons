"""Publish a built file into the public layout, with history as dated snapshots and STAC metadata.

The layout follows the catalog this project ports (rcheetham/ODP-Portolan, Apache-2.0), with its
history kept as Hive-partitioned snapshots:

    <public>/<topic>/<id>/<id>.parquet          the current data; its URL never changes
    <public>/<topic>/<id>/snapshots/snapshot_date=<YYYY-MM-DD>/<id>.parquet
                                                 each extract that changed, kept as published
    <public>/<topic>/<id>/<id>.pmtiles          vector tiles of the current data
    <public>/<topic>/<id>/collection.json       STAC Collection: columns, snapshots, files

So a reader gets today's rows from one file, and the rows as of a past date with
read_parquet('.../snapshots/*/*.parquet', hive_partitioning = true) where snapshot_date = ...
The snapshot taken on a day is the current file as published that day; history starts at the
first capture. A second change on the same day replaces that day's snapshot.

An item published by year keeps one current file per year instead, as a Hive partition, and no snapshots:
a log partitioned by year is its own history.

    <public>/<topic>/<id>/year=<YYYY>/<id>.parquet

A year's file never shrinks: when a newly built year has fewer rows than the one published (or
none at all), publishing fails before it writes anything. See shrinkage().

A file whose rows hash the same as the current file's is not published again: the hash is
order-independent, so a source that returns the same rows in another order changes nothing.

The collection.json is the record of what is published, so publishing needs no other state.
Column descriptions come from dbt's YAML (through the Dagster asset metadata), the one place they
are written.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

from .config import NULL_YEAR

STAC_VERSION = "1.1.0"
EXTENSIONS = [
    "https://stac-extensions.github.io/table/v1.2.0/schema.json",
    "https://stac-extensions.github.io/file/v2.1.0/schema.json",
    "https://stac-extensions.github.io/version/v1.2.0/schema.json",
]
PARQUET = "application/vnd.apache.parquet"
PMTILES = "application/vnd.pmtiles"
# The extent STAC requires for a table with no geometry: the City of Philadelphia.
PHILADELPHIA_BBOX = [-75.2803, 39.8670, -74.9557, 40.1379]


@dataclass
class Item:
    """What to publish: one staging table, mart or history table, and the descriptions that go with it."""

    id: str
    title: str
    topic: str
    description: str
    columns: dict[str, str]  # column name -> description, from dbt (via Dagster metadata)
    source_page: str | None = None
    update_frequency: str | None = None
    spatial: bool = True
    yearly: bool = False
    # A yearly item: the fraction of a published year's rows a new build may lose (0: none).
    shrink_tolerance: float = 0.0
    # Keep each changed extract under snapshots/. None: yes, unless the item is yearly. A yearly item
    # is a log partitioned by year, its own history, and never keeps snapshots.
    snapshots: bool | None = None

    def __post_init__(self):
        if self.snapshots is None:
            self.snapshots = not self.yearly
        if self.yearly and self.snapshots:
            raise ValueError(f"{self.id}: a yearly item keeps no snapshots; its year files are its history")


@dataclass
class Result:
    changed: list[str] = field(default_factory=list)  # asset keys written this run ("" = current)
    unchanged: list[str] = field(default_factory=list)
    version: str | None = None
    rows: int = 0
    null_geometries: int = 0
    pmtiles: str | None = None
    collection: str | None = None


def connect() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect()
    con.execute("install spatial")  # a no-op once DuckDB has cached the extension
    con.execute("load spatial")
    con.execute("set geometry_always_xy = true")  # GeoJSON and GDAL in longitude, latitude order
    return con


def content_hash(con, path: Path) -> str:
    """Order-independent hash of every row: the sum of the row hashes, and the row count."""
    total, n = con.execute(f"select coalesce(sum(hash(t)), 0)::varchar, count(*) from read_parquet('{path}') t").fetchone()
    return f"{total}:{n}"


def multihash(path: Path) -> str:
    """sha2-256 multihash, as STAC's file extension writes checksums."""
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return "1220" + h.hexdigest()


def _write_sorted(con, src: Path, dst: Path, spatial: bool) -> None:
    """Copy rows to dst, Hilbert-sorted when spatial so row groups carry spatial locality."""
    dst.parent.mkdir(parents=True, exist_ok=True)
    tmp = dst.with_suffix(".parquet.tmp")
    order = "order by ST_Hilbert(geometry)" if spatial else ""
    con.execute(f"copy (select * from read_parquet('{src}') {order}) to '{tmp}' (format parquet, compression zstd)")
    os.replace(tmp, dst)


def _pmtiles(con, src: Path, dst: Path, layer: str) -> str | None:
    """Vector tiles through tippecanoe; skipped (None) when tippecanoe is not installed."""
    exe = shutil.which("tippecanoe")
    if exe is None:
        return None
    with tempfile.TemporaryDirectory() as tmp:
        seq = Path(tmp) / f"{layer}.geojsonseq"
        con.execute(f"copy (select * from read_parquet('{src}') where geometry is not null) "
                    f"to '{seq}' (format gdal, driver 'GeoJSONSeq')")
        out = Path(tmp) / f"{layer}.pmtiles"
        subprocess.run([exe, "-q", "-f", "-zg", "--drop-densest-as-needed", "--extend-zooms-if-still-dropping",
                        "-l", layer, "-o", str(out), str(seq)], check=True, capture_output=True)
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(out, dst)
    return str(dst)


def _columns(path: Path, docs: dict[str, str]) -> list[dict]:
    schema = pq.read_schema(path)
    geo = json.loads((schema.metadata or {}).get(b"geo", b"{}") or b"{}")
    out = []
    for f in schema:
        typ = "geometry" if f.name in geo.get("columns", {}) else str(f.type)
        col = {"name": f.name, "type": typ}
        if docs.get(f.name):
            col["description"] = docs[f.name]
        out.append(col)
    return out


def _bbox(con, path: Path) -> list[float] | None:
    row = con.execute(f"select ST_XMin(e), ST_YMin(e), ST_XMax(e), ST_YMax(e) from "
                      f"(select ST_Extent_Agg(geometry) e from read_parquet('{path}'))").fetchone()
    return None if row[0] is None else [round(v, 7) for v in row]


def _union(boxes: list[list[float]]) -> list[float]:
    boxes = [b for b in boxes if b]
    if not boxes:
        return [-180.0, -90.0, 180.0, 90.0]
    return [min(b[0] for b in boxes), min(b[1] for b in boxes), max(b[2] for b in boxes), max(b[3] for b in boxes)]


def _partitions(build: Path) -> dict[str, Path]:
    """year -> built file of that year, from dbt-duckdb's Hive output (year=<YYYY>/data_0.parquet)."""
    out = {}
    for d in sorted(build.glob("year=*")):
        year, built = d.name.split("=", 1)[1], next(d.glob("*.parquet"), None)
        if built:  # an earlier build's folder for a year this build lacks holds no file: the year is missing
            out[NULL_YEAR if year in ("NULL", "", NULL_YEAR) else year] = built
    return out


class PartitionShrank(Exception):
    """A newly built year has fewer rows than the year already published."""


def built_counts(build: Path) -> dict[str, int]:
    """year -> rows of each year a dbt-duckdb partitioned build holds (from the Parquet footers)."""
    return {year: pq.ParquetFile(path).metadata.num_rows for year, path in _partitions(build).items()}


def published_counts(doc: dict | None, item_id: str) -> dict[str, int]:
    """year -> rows of each year a yearly item's collection.json says is published."""
    prefix = f"{item_id}-"
    return {key[len(prefix):]: a.get("table:row_count", 0) for key, a in ((doc or {}).get("assets") or {}).items()
            if key.startswith(prefix) and "data" in a.get("roles", [])}


def shrinkage(published: dict[str, int], built: dict[str, int], tolerance: float = 0.0) -> dict[str, tuple[int, int]]:
    """The years a new build would shrink: year -> (rows published, rows built).

    A year partitioned log only grows: a closed past year keeps its rows or gains revised ones, the
    current year gains new ones. A year that is published but missing from the build, or built
    empty, counts as zero rows. tolerance is the fraction of a year's published rows the build may
    lose (0, the default, allows no loss at all)."""
    if not 0 <= tolerance < 1:
        raise ValueError(f"shrink tolerance must be at least 0 and below 1, not {tolerance}")
    out = {}
    for year, before in sorted(published.items()):
        after = built.get(year, 0)
        if after < before * (1 - tolerance):
            out[year] = (before, after)
    return out


def shrink_message(item_id: str, shrunk: dict[str, tuple[int, int]]) -> str:
    years = "; ".join(f"{y}: {b} published, {a} built" for y, (b, a) in shrunk.items())
    return f"{item_id}: a new build has fewer rows than the published year ({years}). Nothing was published."


def publish(item: Item, build: Path, store, now: datetime | None = None) -> Result:
    """Publish one built file (or one dbt-duckdb partitioned folder, for a yearly item) into a
    store (store.LocalStore or store.GcsStore). New files are written on local disk, then put."""
    now = now or datetime.now(UTC)
    stamp = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    folder = f"{item.topic}/{item.id}"
    coll_rel = f"{folder}/collection.json"
    text = store.read_text(coll_rel)
    doc = json.loads(text) if text else None
    assets = dict((doc or {}).get("assets", {}))
    version = now.date().isoformat()
    if item.yearly:  # before anything is written: a year that would shrink stops the whole publish
        shrunk = shrinkage(published_counts(doc, item.id), built_counts(build), item.shrink_tolerance)
        if shrunk:
            raise PartitionShrank(shrink_message(item.id, shrunk))
    con = connect()
    res = Result()
    work = Path(tempfile.mkdtemp(prefix=f"publish-{item.id}-"))
    sample = None

    try:
        parts = _partitions(build) if item.yearly else {"": build}
        newest_written = None
        for part, src in parts.items():
            key = f"{item.id}-{part}" if part else item.id
            current_rel = f"year={part}/{item.id}.parquet" if part else f"{item.id}.parquet"
            h = content_hash(con, src)
            cur = assets.get(key)
            if cur and cur.get("pdc:content_hash") == h:
                res.unchanged.append(part)
                store.fix_cache_control(f"{folder}/{current_rel}")  # published before no-cache was set
                continue
            dst = work / current_rel
            _write_sorted(con, src, dst, item.spatial)
            rows = con.execute(f"select count(*) from read_parquet('{dst}')").fetchone()[0]
            meta = {
                "href": f"./{current_rel}", "type": PARQUET, "roles": ["data"],
                "title": item.title + (f", {part}" if part and part != NULL_YEAR else ", rows with no date" if part else ""),
                "version": version, "created": stamp, "table:row_count": rows,
                "pdc:content_hash": h, "file:size": dst.stat().st_size, "file:checksum": multihash(dst),
            }
            if item.spatial:
                meta["pdc:bbox"] = _bbox(con, dst)
                meta["pdc:null_geometries"] = con.execute(
                    f"select count(*) from read_parquet('{dst}') where geometry is null").fetchone()[0]
            store.put_file(dst, f"{folder}/{current_rel}")
            assets[key] = meta
            if item.snapshots:
                snap_rel = f"snapshots/snapshot_date={version}/{item.id}.parquet"
                store.put_file(dst, f"{folder}/{snap_rel}")
                assets[f"snapshot-{version}"] = {**meta, "href": f"./{snap_rel}", "roles": ["history"],
                                                "title": f"{item.title}, as published {version}"}
            res.changed.append(part)
            sample = dst
            if part != NULL_YEAR and (newest_written is None or part > newest_written[0]):
                newest_written = (part, dst)

        data = [a for a in assets.values() if "data" in a.get("roles", [])]
        res.rows = sum(a.get("table:row_count", 0) for a in data)
        res.null_geometries = sum(a.get("pdc:null_geometries", 0) for a in data)

        if res.changed and item.spatial and newest_written:
            newest = newest_written[0] if item.yearly else ""
            tiles = _pmtiles(con, newest_written[1], work / f"{item.id}.pmtiles", item.id)
            if tiles:
                store.put_file(Path(tiles), f"{folder}/{item.id}.pmtiles")
                res.pmtiles = f"{store}/{folder}/{item.id}.pmtiles"
                assets[f"{item.id}-tiles"] = {"href": f"./{item.id}.pmtiles", "type": PMTILES, "roles": ["tiles"],
                                              "title": "Vector tiles" + (f" ({newest})" if newest else "")}

        if res.pmtiles is None and f"{item.id}-tiles" in assets:  # tiles kept from an earlier publish
            store.fix_cache_control(f"{folder}/{item.id}.pmtiles")

        if res.changed or doc is None:
            res.version = version if res.changed else None
            columns = _columns(sample, item.columns) if sample else (doc or {}).get("table:columns", [])
            collection = {
                "type": "Collection",
                "stac_version": STAC_VERSION,
                "stac_extensions": EXTENSIONS,
                "id": item.id,
                "title": item.title,
                "description": item.description,
                "license": "other",
                "keywords": [item.topic],
                "extent": {
                    "spatial": {"bbox": [_union([a.get("pdc:bbox") for a in data]) if item.spatial else PHILADELPHIA_BBOX]},
                    "temporal": {"interval": [[None, None]]},
                },
                "version": version if res.changed else (doc or {}).get("version"),
                "updated": stamp,
                "table:row_count": res.rows,
                "table:columns": columns,
                "pdc:update_frequency": item.update_frequency,
                "links": [{"rel": "license", "href": item.source_page, "title": "Terms on the source's page"},
                          {"rel": "about", "href": item.source_page, "type": "text/html"}] if item.source_page else [],
                "assets": dict(sorted(assets.items())),
            }
            if item.spatial:
                collection["table:primary_geometry"] = "geometry"
            store.put_text(coll_rel, json.dumps(collection, indent=2) + "\n")  # last: the pointer to the rest
    finally:
        shutil.rmtree(work, ignore_errors=True)
    res.collection = f"{store}/{coll_rel}"
    return res


def write_catalog(store, title: str = "Philly Data Commons") -> str:
    """The root STAC Catalog: a child link to every <topic>/<id>/collection.json in the store, and a
    describedby link to the dbt docs page (docs/index.html, written after the catalog in the same
    run)."""
    children = [c for c in store.list(suffix="/collection.json") if c.count("/") == 2]
    cat = {
        "type": "Catalog", "stac_version": STAC_VERSION, "id": "phl-data-commons", "title": title,
        "description": "Philadelphia civic datasets as GeoParquet and PMTiles, versioned, with column descriptions.",
        "links": [{"rel": "root", "href": "./catalog.json", "type": "application/json"},
                  {"rel": "describedby", "href": "./docs/index.html", "type": "text/html",
                   "title": "dbt docs: every table, its columns and types, its SQL, and lineage"}]
        + [{"rel": "child", "href": f"./{c}", "type": "application/json",
            "title": json.loads(store.read_text(c)).get("title")} for c in children],
    }
    store.put_text("catalog.json", json.dumps(cat, indent=2) + "\n")
    return f"{store}/catalog.json"
