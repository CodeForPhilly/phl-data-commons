"""The whole project loads (dbt parse only), with the names and public addresses it promises."""

import dagster as dg

from phl_data_commons.components.staged_dbt import PUBLISHED
from phl_data_commons.definitions import defs

GRAPH = defs.resolve_asset_graph()

# Every collection published, as <topic>/<id>: live sites read these paths, so a change here
# breaks them. Each folder holds <id>.parquet and collection.json (and, when spatial, <id>.pmtiles;
# when not by year, snapshots/), beside catalog.json and docs/index.html at the root.
PUBLISHED_PATHS = sorted([
    "boundaries/city_limits", "boundaries/council_districts_2024", "boundaries/neighborhoods",
    "boundaries/pa_house_districts_2022", "boundaries/pa_senate_districts_2022", "boundaries/police_districts",
    "boundaries/political_wards", "boundaries/school_catchments_elementary", "boundaries/zip_codes",
    "elections_politics/polling_places", "elections_politics/polling_places_history",
    "indicators/district_year_indicators", "land_use_zoning/zoning_descriptions",
    "public_safety/philly_gun_violence_dashboard_shootings", "public_safety/philly_gun_violence_dashboard_stats",
    "public_safety/shooting_victims", "transportation/bike_network", "transportation/septa_regional_rail_stations",
    # added with the plain-asset layout
    "transportation/indego_stations", "economy/li_demolitions", "public_safety/li_imm_dang", "public_safety/li_unsafe",
    "public_safety/ppd_complainant_demographics", "public_safety/ppd_complaint_disciplines",
    "public_safety/ppd_complaints", "public_safety/ppd_complaints_history",
    # free food, as PHLASK scraped it before
    "health_human_services/share_food_program_food_sites", "health_human_services/sharing_excess_distribution_events",
])


def published() -> dict[str, dict]:
    out = {}
    for key in GRAPH.get_all_asset_keys():
        meta = GRAPH.get(key).metadata.get(PUBLISHED)
        if meta:
            out[f"{meta.value['topic']}/{meta.value['id']}"] = meta.value
    return out


def test_the_published_paths_are_pinned():
    assert sorted(published()) == PUBLISHED_PATHS
    keys = {k.to_user_string() for k in GRAPH.get_all_asset_keys() if k.path[0] == "published"}
    assert keys == {f"published/{p.split('/')[1]}" for p in PUBLISHED_PATHS} | {"published/catalog", "published/docs"}


def test_each_source_is_publisher_then_table_and_feeds_its_staging_model():
    for publisher, table in [("phila", "council_districts_2024"), ("phila", "shooting_victims"),
                             ("phila", "li_demolitions"), ("septa", "regional_rail_stations"), ("indego", "stations"),
                             ("share_food_program", "food_sites"), ("sharing_excess", "distribution_events")]:
        node = GRAPH.get(dg.AssetKey([publisher, table]))
        assert node.group_name == publisher
        assert dg.AssetKey([publisher, table]) in GRAPH.get(dg.AssetKey(f"stg_{publisher}__{table}")).parent_keys
    assert GRAPH.get(dg.AssetKey(["phila", "shooting_victims"])).partitions_def is not None
    schema = GRAPH.get(dg.AssetKey("stg_phila__council_districts_2024")).metadata["dagster/column_schema"]
    assert all(c.description for c in schema.columns)


def test_shooting_victims_publishes_by_year_behind_a_blocking_check():
    p = published()["public_safety/shooting_victims"]
    assert p["by_year"] and p["model"] == "stg_phila__shooting_victims" and p["geometry"]
    spec = GRAPH.get_check_spec(dg.AssetCheckKey(dg.AssetKey("stg_phila__shooting_victims"), "partitions_never_shrink"))
    assert spec.blocking
    for mart in ["public_safety/philly_gun_violence_dashboard_shootings", "public_safety/philly_gun_violence_dashboard_stats",
                 "indicators/district_year_indicators"]:  # so the blocking check stops them too
        key = dg.AssetKey(["published", mart.split("/")[1]])
        assert dg.AssetKey("stg_phila__shooting_victims") in GRAPH.get(key).parent_keys
    assert not published()["public_safety/ppd_complaints"]["geometry"]
    assert published()["elections_politics/polling_places_history"]["snapshots"] is False


def test_schedules_and_jobs_keep_their_names():
    repo = defs.get_repository_def()
    assert {s.name for s in repo.schedule_defs} == {"nightly_refresh", "nightly_shooting_victims_years"}
    for s in repo.schedule_defs:
        assert s.default_status == dg.DefaultScheduleStatus.RUNNING
    refresh = repo.get_job("refresh").asset_layer.selected_asset_keys
    assert dg.AssetKey(["phila", "shooting_victims"]) not in refresh
    assert {dg.AssetKey(["indego", "stations"]), dg.AssetKey(["published", "docs"])} <= refresh


def test_the_docs_page_comes_after_every_dbt_model():
    docs = dg.AssetKey(["published", "docs"])
    ancestors, todo = set(), [docs]
    while todo:
        for parent in GRAPH.get(todo.pop()).parent_keys:
            if parent not in ancestors:
                ancestors.add(parent)
                todo.append(parent)
    models = {k for k in GRAPH.get_all_asset_keys() if "dbt" in (GRAPH.get(k).kinds or set())} - {docs}
    assert models <= ancestors
