"""backlog.yaml stays actionable, and promoting a listing writes what the README says it does."""

import importlib.util
import shutil
from pathlib import Path

import duckdb
import pytest
import yaml

from phl_data_commons.lib import arcgis, backlog, carto
from phl_data_commons.lib.config import DBT_DIR, REPO_ROOT
from phl_data_commons.lib.publish import PUBLISHERS

SCRIPT = REPO_ROOT / "scripts" / "new_collection.py"
spec = importlib.util.spec_from_file_location("new_collection", SCRIPT)
new_collection = importlib.util.module_from_spec(spec)
spec.loader.exec_module(new_collection)

REQUIRED = {"id", "title", "topic", "publisher", "name", "source", "kind", "update_frequency", "frequency_source",
            "license", "status", "checked", "rows", "geometry"}


def published_ids() -> set[str]:
    ids = set()
    for path in (DBT_DIR / "models").rglob("*.yml"):
        for model in (yaml.safe_load(path.read_text()) or {}).get("models", []):
            if "published" in (model.get("meta") or {}):
                ids.add(model["meta"]["published"]["id"])
    return ids


def loaded_assets() -> set[tuple[str, str]]:
    """<publisher>/<name> of every table the ArcGIS and Carto lists already load."""
    assets = set()
    for read, filename in [(arcgis.read, backlog.LOADERS["arcgis"]), (carto.read, backlog.LOADERS["carto"])]:
        for path in backlog.DEFS.glob(f"*/{filename}"):
            assets |= {(path.parent.name, name) for name in read(path)[1]}
    return assets


def test_every_listing_says_what_it_takes_to_load_it():
    entries = backlog.listings()
    assert len({e["id"] for e in entries}) == len(entries)
    for e in entries:
        assert REQUIRED <= e.keys(), f"{e['id']} lacks {REQUIRED - e.keys()}"
        assert e["status"] in backlog.STATUSES
        assert ("url" in e) == (e["source"] == "arcgis") and ("table" in e) == (e["source"] == "carto")
        assert e["publisher"] in PUBLISHERS
        if e["status"] == "ready":
            backlog.loader_line(e)  # a loader reads its source, and its URL has the shape that loader needs
        else:
            assert e.get("notes"), f"{e['id']} is {e['status']} without saying why"


def test_no_listing_is_already_loaded_or_published():
    entries = backlog.listings()
    assert not {e["id"] for e in entries} & published_ids()
    assert not {(e["publisher"], e["name"]) for e in entries} & loaded_assets()


ENTRIES = """# a header that stays
listings:
- id: septa_a
  title: A
  name: a
  notes: 'two
    lines'
- id: septa_b
  title: B
  name: b
- id: septa_c
  title: C
  name: c
"""


def test_remove_deletes_one_listing_and_keeps_the_rest_as_written(tmp_path):
    path = tmp_path / "backlog.yaml"
    path.write_text(ENTRIES)
    backlog.remove("septa_a", path)
    assert path.read_text().startswith("# a header that stays\nlistings:\n- id: septa_b\n")
    backlog.remove("septa_c", path)
    assert [e["id"] for e in backlog.listings(path)] == ["septa_b"]
    with pytest.raises(KeyError):
        backlog.remove("septa_c", path)


def listing(**kw) -> dict:
    """A listing for a SEPTA layer that does not exist, so the repo's own files never already have it."""
    return {"id": "septa_test_stops", "title": "SEPTA Test Stops", "topic": "transportation",
            "publisher": "septa", "name": "test_stops", "source": "arcgis",
            "url": "https://services2.arcgis.com/9U43PSoL47wawX5S/arcgis/rest/services/Test_Stops/FeatureServer/0",
            "kind": "layer", "update_frequency": "not stated",
            "frequency_source": "https://opendataphilly.org/datasets/septa-routes-stops-locations/", **kw}


def test_promote_adds_one_line_to_the_publishers_list_and_only_once(tmp_path):
    shutil.copytree(backlog.DEFS / "septa", tmp_path / "septa")
    before = (tmp_path / "septa" / "arcgis_layers.yaml").read_text()
    path, created = backlog.add_to_loader(listing(), tmp_path)
    assert created == [] and path.read_text() == before + "  - {name: test_stops, service: Test_Stops}\n"
    with pytest.raises(ValueError, match="already"):
        backlog.add_to_loader(listing(), tmp_path)
    with pytest.raises(ValueError, match="needs a YAML file of its own"):  # another organization needs its own file
        backlog.add_to_loader(listing(name="x", url="https://services.arcgis.com/other/arcgis/rest/services/X/FeatureServer/2"), tmp_path)


def test_promote_gives_a_new_publisher_its_list_and_the_module_that_loads_it(tmp_path):
    entry = listing(publisher="newpub", name="lots", url="https://services9.arcgis.com/Org/arcgis/rest/services/Lots/FeatureServer/3")
    path, created = backlog.add_to_loader(entry, tmp_path)
    assert created == [tmp_path / "newpub" / "arcgis.py", path]
    config = yaml.safe_load(path.read_text())
    assert config == {"services": "https://services9.arcgis.com/Org/arcgis/rest/services",
                      "layers": [{"name": "lots", "service": "Lots", "layer": 3}]}
    module = created[0].read_text()
    compile(module, "arcgis.py", "exec")
    assert 'newpub_arcgis = layers("newpub", ' in module


def test_carto_listings_get_a_carto_line():
    root, line = backlog.loader_line({"id": "x", "source": "carto", "table": "permits", "name": "li_permits"})
    assert root == "https://phl.carto.com/api/v2/sql" and line == "  - {table: permits, name: li_permits}\n"


def land(data_root: Path, publisher: str, table: str):
    folder = data_root / "raw" / publisher / table / "rows"
    folder.mkdir(parents=True)
    duckdb.sql(f"copy (select 1::bigint as fid, 'B' as route, 'NRG' as station, 'x' as _dlt_id, 'POINT' as geometry) "
               f"to '{folder}/part.parquet' (format parquet)")


def test_new_collection_fills_the_model_and_source_from_the_listing_and_retires_it(tmp_path, data_root, monkeypatch):
    dbt = tmp_path / "dbt"
    shutil.copytree(DBT_DIR / "models" / "staging" / "septa", dbt / "models" / "staging" / "septa")
    path = tmp_path / "backlog.yaml"
    path.write_text(yaml.safe_dump({"listings": [listing(), listing(id="septa_other", name="other")]}, sort_keys=False))
    monkeypatch.setattr(new_collection, "DBT_DIR", dbt)
    monkeypatch.setattr(backlog, "BACKLOG", path)
    land(data_root, "septa", "test_stops")

    assert new_collection.main(["septa", "test_stops"]) == 0
    folder = dbt / "models" / "staging" / "septa"
    [model] = yaml.safe_load((folder / "stg_septa__test_stops.yml").read_text())["models"]
    assert model["meta"]["published"] == {
        "id": "septa_test_stops", "topic": "transportation", "title": "SEPTA Test Stops",
        "source_page": "https://opendataphilly.org/datasets/septa-routes-stops-locations/", "update_frequency": "not stated"}
    assert not model["description"].startswith(new_collection.STUB)
    assert [c["name"] for c in model["columns"]] == ["fid", "route", "station", "geometry"]
    [source] = yaml.safe_load((folder / "_septa__sources.yml").read_text())["sources"]
    names = [t["name"] for t in source["tables"]]
    assert "test_stops" in names and names == sorted(names)
    [entry] = [t for t in source["tables"] if t["name"] == "test_stops"]
    assert entry["meta"] == {"dagster": {"asset_key": ["septa", "test_stops"]}}
    assert [e["id"] for e in backlog.listings(path)] == ["septa_other"]


def test_a_new_publishers_dbt_source_reads_raw_rows_like_every_other(tmp_path, data_root, monkeypatch):
    path = tmp_path / "backlog.yaml"
    path.write_text(yaml.safe_dump({"listings": [listing(publisher="newpub", name="lots")]}, sort_keys=False))
    monkeypatch.setattr(new_collection, "DBT_DIR", tmp_path / "dbt")
    monkeypatch.setattr(backlog, "BACKLOG", path)
    land(data_root, "newpub", "lots")

    assert new_collection.main(["newpub", "lots"]) == 0
    [source] = yaml.safe_load((tmp_path / "dbt/models/staging/newpub/_newpub__sources.yml").read_text())["sources"]
    [septa] = yaml.safe_load((DBT_DIR / "models/staging/septa/_septa__sources.yml").read_text())["sources"]
    assert source["meta"] == {"external_location": septa["meta"]["external_location"].replace("/septa/", "/newpub/")}
    assert source["name"] == "newpub" and [t["name"] for t in source["tables"]] == ["lots"]


def test_a_listing_loaded_by_year_gets_a_by_year_line():
    entry = {"id": "x", "source": "carto", "table": "permits", "name": "li_permits", "mode": "yearly",
             "date_col": "permitissuedate", "first_year": 2007, "edit_col": "mostrecentinsp"}
    assert backlog.loader_line(entry)[1] == (
        "  - {table: permits, name: li_permits, by_year: permitissuedate, first_year: 2007, changed: mostrecentinsp}\n")


def test_a_table_loaded_by_year_gets_a_year_column_and_one_file_per_year():
    assert new_collection.year_column("phila", "shooting_victims") == "date_"
    assert new_collection.year_column("phila", "polling_places") is None
    [model] = new_collection.model_yaml("phila", "shooting_victims", [("datex", "VARCHAR")], by_year="date_")["models"]
    assert model["config"] == {"options": {"partition_by": "year", "overwrite": True}}
    assert model["columns"][-1]["name"] == "year"
    assert model["columns"][-1]["meta"] == {"expr": 'left(cast("datex" as varchar), 4)'}  # as stg_phila__shooting_victims
