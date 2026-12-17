"""Publish a built file into the public layout, one version per change, with STAC metadata.

The layout follows the catalog this project ports (rcheetham/ODP-Portolan, Apache-2.0):

    <public>/<topic>/<id>/<id>.parquet                 the current version; its URL never changes
    <public>/<topic>/<id>/versions/<version>.parquet   each earlier version, never changed again
    <public>/<topic>/<id>/<id>.pmtiles                 vector tiles of the current version
    <public>/<topic>/<id>/collection.json              STAC Collection: columns, versions, files

A yearly dataset keeps one current file per year instead, as a Hive partition:

    <public>/<topic>/<id>/year=<YYYY>/<id>.parquet
    <public>/<topic>/<id>/versions/<YYYY>/<version>.parquet

A version is the UTC date of the run (2026-12-17, or 2026-12-17-2 for a second change that
day). A file whose rows hash the same as the current version's is not published again: the hash
is order-independent, so a source that returns the same rows in another order changes nothing.

The collection.json is the record of what is published, so publishing needs no other state.
Column descriptions come from the dbt manifest: dbt's YAML is the one place they are written.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import tempfile
from dataclasses import dataclass, field
from datetime import datetime, timezone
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
    """What to publish: one dataset or mart, and the descriptions that go with it."""

    id: str
    title: str
    topic: str
    description: str
    columns: dict[str, str]  # column name -> description, from the dbt manifest
    source_page: str | None = None
    update_frequency: str | None = None
    spatial: bool = True
    yearly: bool = False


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


def manifest_item(manifest: dict, model: str, **kw) -> tuple[str, dict[str, str], dict]:
    """A model's description, column descriptions and meta from dbt's manifest.json."""
    node = next(n for n in manifest["nodes"].values() if n["resource_type"] == "model" and n["name"] == model)
    return node.get("description", ""), {c: v.get("description", "") for c, v in node["columns"].items()}, node.get("meta", {})


def _next_version(today: str, taken: set[str]) -> str:
    if today not in taken:
        return today
    n = 2
    while f"{today}-{n}" in taken:
        n += 1
    return f"{today}-{n}"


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


def _bbox(con, files: list[Path]) -> list[float]:
    globs = ", ".join(f"'{f}'" for f in files)
    row = con.execute(f"select ST_XMin(e), ST_YMin(e), ST_XMax(e), ST_YMax(e) from "
                      f"(select ST_Extent_Agg(geometry) e from read_parquet([{globs}]))").fetchone()
    return [-180.0, -90.0, 180.0, 90.0] if row[0] is None else [round(v, 7) for v in row]


def _partitions(build: Path) -> dict[str, Path]:
    """year -> built file of that year, from dbt-duckdb's Hive output (year=<YYYY>/data_0.parquet)."""
    out = {}
    for d in sorted(build.glob("year=*")):
        year = d.name.split("=", 1)[1]
        out[NULL_YEAR if year in ("NULL", "", NULL_YEAR) else year] = next(d.glob("*.parquet"))
    return out


def publish(item: Item, build: Path, public_root: Path, now: datetime | None = None) -> Result:
    """Publish one built file (or one dbt-duckdb partitioned folder, for a yearly item)."""
    now = now or datetime.now(timezone.utc)
    stamp = now.isoformat(timespec="seconds").replace("+00:00", "Z")
    folder = public_root / item.topic / item.id
    coll_path = folder / "collection.json"
    doc = json.loads(coll_path.read_text()) if coll_path.exists() else None
    assets = dict((doc or {}).get("assets", {}))
    taken = {a["version"] for a in assets.values() if "version" in a}
    version = _next_version(now.date().isoformat(), taken)
    con = connect()
    res = Result()

    parts = _partitions(build) if item.yearly else {"": build}
    for part, src in parts.items():
        key = f"{item.id}-{part}" if part else item.id
        current_rel = f"year={part}/{item.id}.parquet" if part else f"{item.id}.parquet"
        h = content_hash(con, src)
        cur = assets.get(key)
        if cur and cur.get("pdc:content_hash") == h:
            res.unchanged.append(part)
            continue
        if cur:  # archive the outgoing current file before replacing it
            arch_rel = f"versions/{part + '/' if part else ''}{cur['version']}.parquet"
            (folder / arch_rel).parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(folder / current_rel, folder / arch_rel)
            assets[f"version-{part + '-' if part else ''}{cur['version']}"] = {
                **{k: v for k, v in cur.items() if k != "roles"}, "href": f"./{arch_rel}", "roles": ["archive"],
            }
        _write_sorted(con, src, folder / current_rel, item.spatial)
        dst = folder / current_rel
        rows = con.execute(f"select count(*) from read_parquet('{dst}')").fetchone()[0]
        assets[key] = {
            "href": f"./{current_rel}", "type": PARQUET, "roles": ["data"],
            "title": f"{item.title}" + (f", {part}" if part and part != NULL_YEAR else ", rows with no date" if part else ""),
            "version": version, "created": stamp, "table:row_count": rows,
            "pdc:content_hash": h, "file:size": dst.stat().st_size, "file:checksum": multihash(dst),
        }
        res.changed.append(part)

    current_files = [folder / a["href"][2:] for k, a in assets.items() if "data" in a.get("roles", [])]
    res.rows = sum(con.execute(f"select count(*) from read_parquet('{f}')").fetchone()[0] for f in current_files)
    if item.spatial:
        globs = ", ".join(f"'{f}'" for f in current_files)
        res.null_geometries = con.execute(f"select count(*) from read_parquet([{globs}]) where geometry is null").fetchone()[0]

    if res.changed and item.spatial:
        newest = max((p for p in parts if p != NULL_YEAR), default="") if item.yearly else ""
        tiles_src = folder / (f"year={newest}/{item.id}.parquet" if newest else f"{item.id}.parquet")
        res.pmtiles = _pmtiles(con, tiles_src, folder / f"{item.id}.pmtiles", item.id)
        if res.pmtiles:
            assets[f"{item.id}-tiles"] = {"href": f"./{item.id}.pmtiles", "type": PMTILES, "roles": ["tiles"],
                                          "title": "Vector tiles" + (f" ({newest})" if newest else "")}

    if res.changed or doc is None:
        res.version = version
        sample = current_files[0]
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
                "spatial": {"bbox": [_bbox(con, current_files) if item.spatial else PHILADELPHIA_BBOX]},
                "temporal": {"interval": [[None, None]]},
            },
            "version": version if res.changed else (doc or {}).get("version"),
            "updated": stamp,
            "table:row_count": res.rows,
            "table:columns": _columns(sample, item.columns),
            "pdc:update_frequency": item.update_frequency,
            "links": [{"rel": "license", "href": item.source_page, "title": "Terms on the source's page"},
                      {"rel": "about", "href": item.source_page, "type": "text/html"}] if item.source_page else [],
            "assets": dict(sorted(assets.items())),
        }
        if item.spatial:
            collection["table:primary_geometry"] = "geometry"
        folder.mkdir(parents=True, exist_ok=True)
        tmp = coll_path.with_suffix(".json.tmp")
        tmp.write_text(json.dumps(collection, indent=2) + "\n")
        os.replace(tmp, coll_path)
    res.collection = str(coll_path)
    return res


def write_catalog(public_root: Path, title: str = "Philly Data Commons") -> Path:
    """The root STAC Catalog: a child link to every collection.json under the public root."""
    children = sorted(public_root.glob("*/*/collection.json"))
    cat = {
        "type": "Catalog", "stac_version": STAC_VERSION, "id": "phl-data-commons", "title": title,
        "description": "Philadelphia civic datasets as GeoParquet and PMTiles, versioned, with column descriptions.",
        "links": [{"rel": "root", "href": "./catalog.json", "type": "application/json"}]
        + [{"rel": "child", "href": f"./{c.relative_to(public_root)}", "type": "application/json",
            "title": json.loads(c.read_text()).get("title")} for c in children],
    }
    public_root.mkdir(parents=True, exist_ok=True)
    out = public_root / "catalog.json"
    out.write_text(json.dumps(cat, indent=2) + "\n")
    return out
