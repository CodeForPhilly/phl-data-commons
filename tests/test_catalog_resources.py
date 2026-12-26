"""scripts/catalog_resources.py writes the OpenDataPhilly catalog's resource entries from the dbt
YAML's source pages and a live catalog, and merges them into a JKAN page without touching the rest."""

import importlib.util
import json

import yaml

from phl_data_commons.lib.config import NULL_YEAR, REPO_ROOT

SCRIPT = REPO_ROOT / "scripts" / "catalog_resources.py"
spec = importlib.util.spec_from_file_location("catalog_resources", SCRIPT)
catalog_resources = importlib.util.module_from_spec(spec)
spec.loader.exec_module(catalog_resources)

BASE = "https://storage.googleapis.com/data.phl.io"
PAGE = """---
category:
- Transportation
notes: "Bike lanes."
resources:
- description: ''
  format: CSV
  name: Bike Network (CSV)
  url: https://hub.arcgis.com/bike.csv
- description: old
  format: GeoParquet
  name: Bike Network (old link)
  url: http://data.phl.io/transportation/bike_network/bike_network.parquet
schema: philadelphia
title: Bike Network
---
"""


def lake(tmp_path):
    """A live catalog with one spatial table (tiles and snapshots) and one table published by year."""
    root = tmp_path / "lake"
    bike = {"title": "Bike Network", "table:primary_geometry": "geometry", "assets": {
        "bike_network": {"roles": ["data"]}, "snapshot-2026-12-01": {"roles": ["history"]},
        "bike_network-tiles": {"roles": ["visual"]}}}
    shootings = {"title": "Shooting Victims", "table:primary_geometry": "geometry", "assets": {
        "shooting_victims-2015": {"roles": ["data"]}, "shooting_victims-2026": {"roles": ["data"]},
        f"shooting_victims-{NULL_YEAR}": {"roles": ["data"]}}}
    for path, doc in [("transportation/bike_network", bike), ("public_safety/shooting_victims", shootings)]:
        (root / path).mkdir(parents=True)
        (root / path / "collection.json").write_text(json.dumps(doc))
    (root / "catalog.json").write_text(json.dumps({"links": [
        {"rel": "root", "href": "./catalog.json"},
        {"rel": "child", "href": "./transportation/bike_network/collection.json"},
        {"rel": "child", "href": "./public_safety/shooting_victims/collection.json"}]}))
    return root / "catalog.json"


MODELS = [
    {"id": "bike_network", "topic": "transportation", "title": "Bike Network",
     "source_page": "https://opendataphilly.org/datasets/bike-network/"},
    {"id": "shooting_victims", "topic": "public_safety", "title": "Shooting Victims",
     "source_page": "https://opendataphilly.org/datasets/shooting-victims/"},
    {"id": "neighborhoods", "topic": "boundaries", "title": "Neighborhoods",
     "source_page": "https://www.arcgis.com/home/item.html?id=x"},
    {"id": "street_centerline", "topic": "transportation", "title": "Street Centerlines",
     "source_page": "https://opendataphilly.org/datasets/street-centerlines/"},
]


def test_the_entries_link_what_is_live_and_skip_the_rest(tmp_path):
    pages, skipped = catalog_resources.plan(MODELS, catalog_resources.live_collections(str(lake(tmp_path))), BASE)
    assert sorted(pages) == ["bike-network", "shooting-victims"]
    assert [r["format"] for r in pages["bike-network"]] == ["GeoParquet", "PMTiles", "STAC"]
    assert pages["bike-network"][0]["url"] == f"{BASE}/transportation/bike_network/bike_network.parquet"
    assert "snapshots/" in pages["bike-network"][0]["description"]
    assert all(set(r) == {"name", "format", "url", "description"} for rs in pages.values() for r in rs)
    [by_year, stac] = pages["shooting-victims"]
    assert by_year["url"].endswith("/public_safety/shooting_victims/README.md") and "2015 to 2026" in by_year["description"]
    assert stac["url"].endswith("/shooting_victims/collection.json")
    assert skipped == ["boundaries/neighborhoods: no OpenDataPhilly page (https://www.arcgis.com/home/item.html?id=x)",
                       "transportation/street_centerline: not in the live catalog yet"]


def test_the_dbt_yaml_maps_every_published_table_to_a_page_or_none():
    models = catalog_resources.published_models()
    assert len(models) == 76
    assert {m["model"] for m in models if m["id"] == "bike_network"} == {"stg_phila__bike_network"}


def test_merge_replaces_only_this_projects_entries_and_is_idempotent(tmp_path):
    pages, _ = catalog_resources.plan(MODELS, catalog_resources.live_collections(str(lake(tmp_path))), BASE)
    merged = catalog_resources.merge(PAGE, pages["bike-network"])
    front = yaml.safe_load(merged.split("---\n")[1])
    assert front["resources"][0]["name"] == "Bike Network (CSV)"  # the publisher's entries stay first
    assert "Bike Network (old link)" not in merged  # an earlier entry of this project is replaced
    assert len(front["resources"]) == 1 + 3 and front["title"] == "Bike Network" and front["schema"] == "philadelphia"
    assert merged.startswith("---\ncategory:\n- Transportation\nnotes: \"Bike lanes.\"\n")  # other lines untouched
    assert catalog_resources.merge(merged, pages["bike-network"]) == merged


def test_main_writes_the_entries_and_the_edited_pages(tmp_path, monkeypatch):
    monkeypatch.setattr(catalog_resources, "published_models", lambda: MODELS)
    jkan = tmp_path / "jkan" / "_datasets"
    jkan.mkdir(parents=True)
    (jkan / "bike-network.md").write_text(PAGE)
    out = tmp_path / "out"
    assert catalog_resources.main(["--catalog", str(lake(tmp_path)), "--jkan", str(jkan.parent), "--out", str(out)]) == 0
    assert sorted(p.name for p in out.glob("*.yaml")) == ["bike-network.yaml", "shooting-victims.yaml"]
    assert len(yaml.safe_load((out / "bike-network.yaml").read_text())["resources"]) == 3
    assert (out / "_datasets" / "bike-network.md").exists()
    assert not (out / "_datasets" / "shooting-victims.md").exists()  # no such page in the checkout
