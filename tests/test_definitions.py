"""The whole project loads, and dbt's descriptions reach the Dagster assets (dbt parse only)."""

import dagster as dg

from phl_data_commons.definitions import defs


def test_each_dataset_is_three_assets_with_lineage_and_documented_columns():
    graph = defs.resolve_asset_graph()
    keys = {k.to_user_string() for k in graph.get_all_asset_keys()}
    for d in ["council_districts_2024", "shooting_victims", "zoning_descriptions"]:
        assert {f"raw/{d}", f"stg_{d}", f"published/{d}"} <= keys
        assert dg.AssetKey(["raw", d]) in graph.get(dg.AssetKey(f"stg_{d}")).parent_keys
    schema = graph.get(dg.AssetKey("stg_council_districts_2024")).metadata["dagster/column_schema"]
    assert all(c.description for c in schema.columns)
    assert graph.get(dg.AssetKey(["raw", "shooting_victims"])).partitions_def is not None
    assert "published/district_year_indicators" in keys and "published/catalog" in keys
    for mart in ["philly_gun_violence_dashboard_shootings", "philly_gun_violence_dashboard_stats"]:
        assert {mart, f"published/{mart}"} <= keys
    shootings = graph.get(dg.AssetKey("philly_gun_violence_dashboard_shootings"))
    assert dg.AssetKey("stg_shooting_victims") in shootings.parent_keys


def test_a_yearly_dataset_has_a_blocking_shrink_check_on_its_staging_model():
    key = dg.AssetCheckKey(dg.AssetKey("stg_shooting_victims"), "partitions_never_shrink")
    spec = defs.resolve_asset_graph().get_check_spec(key)
    assert spec.blocking
    assert not any(k.name == "partitions_never_shrink" for k in defs.resolve_asset_graph().asset_check_keys
                   if k.asset_key == dg.AssetKey("stg_council_districts_2024"))


def test_the_refresh_schedule_sees_each_dbt_models_code_version():
    from phl_data_commons.components.dataset_collection import dbt_code_versions
    from phl_data_commons.lib import config

    versions = dbt_code_versions(defs.get_repository_def(), config.load_datasets(), ["district_year_indicators"])
    assert versions[dg.AssetKey("district_year_indicators")]
    assert versions[dg.AssetKey("stg_council_districts_2024")]


def test_the_docs_page_comes_after_every_model_and_the_catalog_and_versions_with_the_project():
    from phl_data_commons.components.dataset_collection import DOCS_KEY, dbt_code_versions
    from phl_data_commons.lib import config, docs

    graph = defs.resolve_asset_graph()
    node = graph.get(DOCS_KEY)
    assert dg.AssetKey(["published", "catalog"]) in node.parent_keys
    for model in ["stg_council_districts_2024", "district_year_indicators", "polling_places_history"]:
        assert dg.AssetKey(model) in node.parent_keys
    assert node.code_version == docs.project_version(config.DBT_DIR)
    assert not node.child_keys  # nothing waits on it
    versions = dbt_code_versions(defs.get_repository_def(), config.load_datasets(), ["district_year_indicators"])
    assert versions[DOCS_KEY] == node.code_version
    assert DOCS_KEY in defs.get_job_def("refresh").asset_layer.selected_asset_keys
