"""scripts/new_collection.py writes a staging model, and its dbt source entry, from a table's landed rows."""

import importlib.util
import shutil
from pathlib import Path

import duckdb
import yaml

from phl_data_commons.lib.config import DBT_DIR, REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "new_collection.py"
spec = importlib.util.spec_from_file_location("new_collection", SCRIPT)
new_collection = importlib.util.module_from_spec(spec)
spec.loader.exec_module(new_collection)


def land(data_root: Path, publisher: str, table: str):
    folder = data_root / "raw" / publisher / table / "rows"
    folder.mkdir(parents=True)
    duckdb.sql(f"copy (select 1::bigint as fid, 'B' as route, 'NRG' as station, 'x' as _dlt_id, 'POINT' as geometry) "
               f"to '{folder}/part.parquet' (format parquet)")


def test_new_collection_writes_the_model_and_adds_the_table_to_its_source(tmp_path, data_root, monkeypatch):
    dbt = tmp_path / "dbt"
    shutil.copytree(DBT_DIR / "models" / "staging" / "septa", dbt / "models" / "staging" / "septa")
    monkeypatch.setattr(new_collection, "DBT_DIR", dbt)
    land(data_root, "septa", "test_stops")

    assert new_collection.main(["septa", "test_stops"]) == 0
    folder = dbt / "models" / "staging" / "septa"
    assert (folder / "stg_septa__test_stops.sql").read_text() == "{{ stage('septa', 'test_stops') }}\n"
    [model] = yaml.safe_load((folder / "stg_septa__test_stops.yml").read_text())["models"]
    assert [c["name"] for c in model["columns"]] == ["fid", "route", "station", "geometry"]
    assert "config" not in model and "meta" not in model  # meta.published is written by hand
    [source] = yaml.safe_load((folder / "_septa__sources.yml").read_text())["sources"]
    names = [t["name"] for t in source["tables"]]
    assert "test_stops" in names and names == sorted(names)
    [entry] = [t for t in source["tables"] if t["name"] == "test_stops"]
    assert entry["meta"] == {"dagster": {"asset_key": ["septa", "test_stops"]}}
    assert new_collection.main(["septa", "test_stops"]) == 1  # never overwrites without --force


def test_a_new_publishers_dbt_source_reads_raw_rows_like_every_other(tmp_path, data_root, monkeypatch):
    monkeypatch.setattr(new_collection, "DBT_DIR", tmp_path / "dbt")
    land(data_root, "newpub", "lots")

    assert new_collection.main(["newpub", "lots"]) == 0
    [source] = yaml.safe_load((tmp_path / "dbt/models/staging/newpub/_newpub__sources.yml").read_text())["sources"]
    [septa] = yaml.safe_load((DBT_DIR / "models/staging/septa/_septa__sources.yml").read_text())["sources"]
    assert source["meta"] == {"external_location": septa["meta"]["external_location"].replace("/septa/", "/newpub/")}
    assert source["name"] == "newpub" and [t["name"] for t in source["tables"]] == ["lots"]


def test_a_table_loaded_by_year_gets_a_year_column_and_one_file_per_year():
    assert new_collection.year_column("phila", "shooting_victims") == "date_"
    assert new_collection.year_column("phila", "polling_places") is None
    [model] = new_collection.model_yaml("phila", "shooting_victims", [("datex", "VARCHAR")], by_year="date_")["models"]
    assert model["config"] == {"options": {"partition_by": "year", "overwrite": True}}
    assert model["columns"][-1]["name"] == "year"
    assert model["columns"][-1]["meta"] == {"expr": 'left(cast("datex" as varchar), 4)'}  # as stg_phila__shooting_victims
