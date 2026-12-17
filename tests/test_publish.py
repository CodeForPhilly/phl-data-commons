import json
from datetime import UTC, datetime

import pytest

from phl_data_commons.lib import publish
from phl_data_commons.lib.store import LocalStore


def build(con, path, rows):
    """A small GeoParquet file, as dbt-duckdb writes one."""
    values = ", ".join(f"({i}, '{name}', ST_Point({x}, 39.95))" for i, name, x in rows)
    path.parent.mkdir(parents=True, exist_ok=True)
    con.execute(f"copy (select * from (values {values}) t(id, name, geometry)) to '{path}' (format parquet)")


def item(**kw):
    return publish.Item(id="stops", title="Stops", topic="transportation", description="Some stops.",
                        columns={"id": "Stop id.", "name": "Stop name.", "geometry": "Where it is."},
                        source_page="https://example.org/stops", update_frequency="daily", **kw)


DAY1 = datetime(2026, 12, 1, 4, 0, tzinfo=UTC)
DAY2 = datetime(2026, 12, 2, 4, 0, tzinfo=UTC)


def test_first_publish_writes_current_file_and_stac(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)  # no tippecanoe: tiles are skipped
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert (folder / "stops.parquet").exists() and res.version == "2026-12-01"
    assert res.pmtiles is None and res.rows == 2 and res.null_geometries == 0
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["description"] == "Some stops." and doc["table:row_count"] == 2
    cols = {c["name"]: c for c in doc["table:columns"]}
    assert cols["name"]["description"] == "Stop name." and cols["geometry"]["type"] == "geometry"
    assert doc["assets"]["stops"]["file:checksum"].startswith("1220")
    assert doc["extent"]["spatial"]["bbox"][0] == [-75.16, 39.95, -75.15, 39.95]


def test_same_rows_in_another_order_publish_nothing(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16), (2, "b", -75.15)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, src, [(2, "b", -75.15), (1, "a", -75.16)])
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    assert res.changed == [] and res.version is None
    snaps = tmp_path / "public" / "transportation" / "stops" / "snapshots"
    assert [p.name for p in snaps.iterdir()] == ["snapshot_date=2026-12-01"]


def test_each_change_is_a_dated_snapshot_beside_the_current_file(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, src, [(1, "a", -75.16), (3, "c", -75.14)])
    res = publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert res.version == "2026-12-02"
    rows = con.execute(f"select snapshot_date::varchar, count(*) from read_parquet('{folder}/snapshots/*/*.parquet', "
                       "hive_partitioning = true) group by 1 order by 1").fetchall()
    assert rows == [("2026-12-01", 1), ("2026-12-02", 2)]
    assert con.execute(f"select count(*) from '{folder}/stops.parquet'").fetchone()[0] == 2
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["assets"]["snapshot-2026-12-01"]["roles"] == ["history"]
    assert doc["assets"]["snapshot-2026-12-01"]["href"] == "./snapshots/snapshot_date=2026-12-01/stops.parquet"
    assert doc["assets"]["stops"]["version"] == "2026-12-02" and doc["version"] == "2026-12-02"
    # a second change on the same day replaces that day's snapshot
    build(con, src, [(4, "d", -75.13)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY2)
    assert con.execute(f"select count(*) from '{folder}/snapshots/snapshot_date=2026-12-02/stops.parquet'").fetchone()[0] == 1


def test_yearly_publishes_only_the_years_that_changed_and_keeps_no_snapshots(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    build(con, b / "year=2024" / "data_0.parquet", [(1, "a", -75.16)])
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15)])
    publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY1)
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15), (5, "e", -75.12)])
    res = publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY2)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert res.changed == ["2025"] and res.unchanged == ["2024"]
    assert (folder / "year=2024" / "stops.parquet").exists()
    assert not (folder / "snapshots").exists()
    assert res.rows == 3


def test_a_yearly_item_cannot_ask_for_snapshots():
    assert item(yearly=True).snapshots is False and item().snapshots is True
    with pytest.raises(ValueError, match="no snapshots"):
        item(yearly=True, snapshots=True)


def test_catalog_links_every_collection(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    publish.publish(item(), src, LocalStore(tmp_path / "public"), now=DAY1)
    publish.write_catalog(LocalStore(tmp_path / "public"))
    cat = json.loads((tmp_path / "public" / "catalog.json").read_text())
    assert [link["href"] for link in cat["links"] if link["rel"] == "child"] == ["./transportation/stops/collection.json"]
    docs = [link for link in cat["links"] if link["rel"] == "describedby"]
    assert docs == [{"rel": "describedby", "href": "./docs/index.html", "type": "text/html", "title": docs[0]["title"]}]
