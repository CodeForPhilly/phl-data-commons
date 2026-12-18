"""The one-time command that rewrites snapshots published before GeoParquet 1.1 (scripts/)."""

import importlib.util
import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest

from phl_data_commons.lib import publish
from phl_data_commons.lib.store import LocalStore

SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "rewrite_snapshots_geoparquet_1_1.py"
spec = importlib.util.spec_from_file_location("rewrite_snapshots", SCRIPT)
rewrite_snapshots = importlib.util.module_from_spec(spec)
spec.loader.exec_module(rewrite_snapshots)


def old_catalog(tmp_path, monkeypatch) -> tuple[LocalStore, Path]:
    """A collection with two snapshots, then turned back into what develop published: GeoParquet 1.0
    snapshot files, and no pdc:format on their assets."""
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    src = tmp_path / "build" / "stops.parquet"
    src.parent.mkdir()
    store = LocalStore(tmp_path / "public")
    item = publish.Item(id="stops", title="Stops", topic="transportation", description="Stops.",
                        columns={}, sources={"https://example.org/": "septa"}, model="stg_septa__stops")
    for day, n in ((1, 3), (2, 5)):
        con.execute(f"copy (select i as id, ST_Point(-75.2 + i * 0.01, 39.95) as geometry from range({n}) t(i)) "
                    f"to '{src}' (format parquet)")
        publish.publish(item, src, store, now=datetime(2026, 12, day, tzinfo=UTC))
    folder = tmp_path / "public" / "transportation" / "stops"
    doc = json.loads((folder / "collection.json").read_text())
    for a in doc["assets"].values():
        if "history" in a["roles"]:
            path = folder / a["href"]
            con.execute(f"copy (select * exclude (bbox) from read_parquet('{path}', hive_partitioning = false)) "
                        f"to '{path}.old' (format parquet)")
            Path(f"{path}.old").replace(path)
            a.pop("pdc:format")
            a.update({"file:size": path.stat().st_size, "file:checksum": publish.multihash(path)})
    (folder / "collection.json").write_text(json.dumps(doc))
    return store, folder


def test_dry_run_writes_nothing(tmp_path, monkeypatch):
    store, folder = old_catalog(tmp_path, monkeypatch)
    before = {p: p.read_bytes() for p in folder.rglob("*") if p.is_file()}
    assert len(rewrite_snapshots.rewrite(store)) == 2
    assert {p: p.read_bytes() for p in folder.rglob("*") if p.is_file()} == before


def test_apply_rewrites_each_old_snapshot_with_the_same_rows(tmp_path, monkeypatch):
    store, folder = old_catalog(tmp_path, monkeypatch)
    con = publish.connect()
    snaps = sorted((folder / "snapshots").glob("*/stops.parquet"))
    before = [sorted(con.execute(f"select id, ST_AsText(geometry) from read_parquet('{p}', hive_partitioning = false)")
                     .fetchall()) for p in snaps]
    assert json.loads(pq.read_schema(snaps[0]).metadata[b"geo"])["version"] == "1.0.0"
    assert len(rewrite_snapshots.rewrite(store, apply=True)) == 2
    doc = json.loads((folder / "collection.json").read_text())
    for p, rows in zip(snaps, before, strict=True):
        assert json.loads(pq.read_schema(p).metadata[b"geo"])["version"] == "1.1.0"
        assert sorted(con.execute(f"select id, ST_AsText(geometry) from read_parquet('{p}', hive_partitioning = false)")
                      .fetchall()) == rows
        asset = doc["assets"][f"snapshot-{p.parent.name.split('=')[1]}"]
        assert asset["pdc:format"] == publish.GEOPARQUET and asset["file:checksum"] == publish.multihash(p)
    assert rewrite_snapshots.rewrite(store, apply=True) == []  # once


def test_rows_that_differ_stop_the_rewrite(tmp_path, monkeypatch):
    store, folder = old_catalog(tmp_path, monkeypatch)
    monkeypatch.setattr(rewrite_snapshots, "rows", lambda con, path: (str(path), 0))
    before = (folder / "collection.json").read_text()
    with pytest.raises(RuntimeError, match="other rows"):
        rewrite_snapshots.rewrite(store, apply=True)
    assert (folder / "collection.json").read_text() == before


def test_a_run_that_stopped_half_way_can_be_run_again(tmp_path, monkeypatch):
    """The files were put, then the run stopped before collection.json was written (and a refresh
    changed collection.json meanwhile): a second run records the files as they are and keeps the change."""
    store, folder = old_catalog(tmp_path, monkeypatch)
    con = publish.connect()
    snaps = sorted((folder / "snapshots").glob("*/stops.parquet"))
    before = [rewrite_snapshots.rows(con, p) for p in snaps]
    put_text = store.put_text

    def stop(rel, text):
        raise KeyboardInterrupt

    monkeypatch.setattr(store, "put_text", stop)
    with pytest.raises(KeyboardInterrupt):
        rewrite_snapshots.rewrite(store, apply=True)
    monkeypatch.setattr(store, "put_text", put_text)
    assert all("bbox" in pq.read_schema(p).names for p in snaps)  # the files were put
    get_file = store.get_file

    def refresh_meanwhile(rel, local):  # a refresh writes collection.json while this run works
        doc = json.loads((folder / "collection.json").read_text())
        doc["title"] = "Stops, retitled by a refresh"
        (folder / "collection.json").write_text(json.dumps(doc))
        get_file(rel, local)

    monkeypatch.setattr(store, "get_file", refresh_meanwhile)
    assert len(rewrite_snapshots.rewrite(store, apply=True)) == 2
    doc = json.loads((folder / "collection.json").read_text())
    assert doc["title"] == "Stops, retitled by a refresh"
    for p, rows in zip(snaps, before, strict=True):
        assert rewrite_snapshots.rows(con, p) == rows
        asset = doc["assets"][f"snapshot-{p.parent.name.split('=')[1]}"]
        assert asset["pdc:format"] == publish.GEOPARQUET and asset["file:checksum"] == publish.multihash(p)
    assert rewrite_snapshots.rewrite(store) == []
