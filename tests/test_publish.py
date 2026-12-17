import json
from datetime import UTC, datetime

from phl_data_commons.lib import publish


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
    res = publish.publish(item(), src, tmp_path / "public", now=DAY1)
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
    publish.publish(item(), src, tmp_path / "public", now=DAY1)
    build(con, src, [(2, "b", -75.15), (1, "a", -75.16)])
    res = publish.publish(item(), src, tmp_path / "public", now=DAY2)
    assert res.changed == [] and res.version is None
    assert not (tmp_path / "public" / "transportation" / "stops" / "versions").exists()


def test_a_change_archives_the_outgoing_version(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    publish.publish(item(), src, tmp_path / "public", now=DAY1)
    build(con, src, [(1, "a", -75.16), (3, "c", -75.14)])
    res = publish.publish(item(), src, tmp_path / "public", now=DAY2)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert res.version == "2026-12-02"
    assert (folder / "versions" / "2026-12-01.parquet").exists()
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["assets"]["version-2026-12-01"]["roles"] == ["archive"]
    assert doc["assets"]["stops"]["version"] == "2026-12-02" and doc["version"] == "2026-12-02"
    # a second change on the same day gets a suffix
    build(con, src, [(4, "d", -75.13)])
    assert publish.publish(item(), src, tmp_path / "public", now=DAY2).version == "2026-12-02-2"


def test_yearly_publishes_only_the_years_that_changed(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    build(con, b / "year=2024" / "data_0.parquet", [(1, "a", -75.16)])
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15)])
    publish.publish(item(yearly=True), b, tmp_path / "public", now=DAY1)
    build(con, b / "year=2025" / "data_0.parquet", [(2, "b", -75.15), (5, "e", -75.12)])
    res = publish.publish(item(yearly=True), b, tmp_path / "public", now=DAY2)
    folder = tmp_path / "public" / "transportation" / "stops"
    assert res.changed == ["2025"] and res.unchanged == ["2024"]
    assert (folder / "year=2024" / "stops.parquet").exists()
    assert (folder / "versions" / "2025" / "2026-12-01.parquet").exists()
    assert res.rows == 3


def test_manifest_item_and_catalog(tmp_path, monkeypatch):
    manifest = {"nodes": {"model.x.stg_stops": {"resource_type": "model", "name": "stg_stops", "description": "D",
                                                "columns": {"id": {"description": "Id."}}, "meta": {"topic": "t"}}}}
    assert publish.manifest_item(manifest, "stg_stops") == ("D", {"id": "Id."}, {"topic": "t"})
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    build(con, src, [(1, "a", -75.16)])
    publish.publish(item(), src, tmp_path / "public", now=DAY1)
    cat = json.loads(publish.write_catalog(tmp_path / "public").read_text())
    assert [link["href"] for link in cat["links"] if link["rel"] == "child"] == ["./transportation/stops/collection.json"]
