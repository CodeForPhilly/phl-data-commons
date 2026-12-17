"""The row-level history model, built by dbt from two snapshots that differ.

The fixtures hold four recorded polling places. Between the two snapshots one row changed (its
place name was edited for the test), one was added and one was removed; one stayed the same.
"""

import json
from pathlib import Path

import pytest
from dbt.cli.main import dbtRunner

from phl_data_commons.lib.publish import _write, connect  # connect installs DuckDB's spatial extension

FIXTURES = Path(__file__).parent / "fixtures"
DBT_DIR = Path(__file__).resolve().parents[1] / "dbt"


def write_snapshot(root: Path, name: str) -> None:
    snap = json.loads((FIXTURES / name).read_text())
    out = root / "snapshots" / "polling_places" / f"snapshot_date={snap['snapshot_date']}" / "polling_places.parquet"
    out.parent.mkdir(parents=True, exist_ok=True)
    rows_file = out.with_suffix(".json")
    rows_file.write_text(json.dumps(snap["rows"]))
    con = connect()
    con.execute(f"""
        copy (select cast(cartodb_id as double) as cartodb_id, cast(ward as integer) as ward,
                     cast(division as integer) as division, precinct, placename, street_address, zip_code,
                     accessibility_code, parking_code, cast(objectid as double) as objectid,
                     ST_GeomFromText(geometry_wkt) as geometry
              from read_json('{rows_file}')) to '{out}' (format parquet)""")
    rows_file.unlink()


def build_history(tmp_path):
    res = dbtRunner().invoke(["build", "--select", "polling_places_history", "--project-dir", str(DBT_DIR),
                              "--profiles-dir", str(DBT_DIR), "--target-path", str(tmp_path / "target"),
                              "--quiet"])
    assert res.success, res.exception
    con = connect()
    con.execute(f"create view h as select * from '{tmp_path}/build/polling_places_history.parquet'")
    return con


@pytest.fixture
def history(tmp_path, monkeypatch):
    monkeypatch.setenv("PDC_DATA_ROOT", str(tmp_path))
    (tmp_path / "build").mkdir()
    write_snapshot(tmp_path, "polling_places_snapshot_2026-12-01.json")
    write_snapshot(tmp_path, "polling_places_snapshot_2026-12-08.json")
    return build_history(tmp_path)


def test_the_bbox_column_of_newer_snapshots_starts_no_version(tmp_path, monkeypatch):
    """A snapshot published as GeoParquet 1.1 has a bbox covering column the older ones lack; the
    same rows must still hash the same, so the switch starts no new version of any row."""
    monkeypatch.setenv("PDC_DATA_ROOT", str(tmp_path))
    (tmp_path / "build").mkdir()
    write_snapshot(tmp_path, "polling_places_snapshot_2026-12-01.json")
    snaps = tmp_path / "snapshots" / "polling_places"
    _write(connect(), snaps / "snapshot_date=2026-12-01" / "polling_places.parquet",
           snaps / "snapshot_date=2026-12-08" / "polling_places.parquet", spatial=True)
    h = build_history(tmp_path)
    assert "bbox" not in [r[0] for r in h.execute("describe h").fetchall()]
    rows = h.execute("select precinct, valid_from::varchar, valid_to from h order by precinct").fetchall()
    assert rows == [(p, "2026-12-01", None) for p in ("0101", "0102", "0103")]


def test_each_version_has_a_validity_window(history):
    rows = history.execute(
        "select precinct, valid_from::varchar, valid_to::varchar from h order by precinct, valid_from").fetchall()
    assert rows == [
        ("0101", "2026-12-01", None),  # unchanged: one version, still current
        ("0102", "2026-12-01", "2026-12-08"),  # changed: the old version ends ...
        ("0102", "2026-12-08", None),  # ... where the new one starts
        ("0103", "2026-12-01", "2026-12-08"),  # removed: ends at the snapshot without it
        ("0104", "2026-12-08", None),  # added
    ]


def test_current_as_of_and_changes(history):
    current = history.execute("select precinct from h where valid_to is null order by 1").fetchall()
    assert current == [("0101",), ("0102",), ("0104",)]
    as_of = history.execute("select precinct, placename from h where valid_from <= date '2026-12-05' "
                            "and (valid_to is null or valid_to > date '2026-12-05') order by 1").fetchall()
    assert [p for p, _ in as_of] == ["0101", "0102", "0103"]
    assert "MOVED" not in dict(as_of)["0102"]
    changed = history.execute("select distinct precinct from h where valid_from > date '2026-12-01' "
                              "or valid_to between date '2026-12-02' and date '2026-12-08' order by 1").fetchall()
    assert changed == [("0102",), ("0103",), ("0104",)]
    assert history.execute("select count(distinct row_hash) from h where precinct = '0102'").fetchone()[0] == 2
