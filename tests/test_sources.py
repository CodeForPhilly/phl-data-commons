"""The loaders, against recorded responses (tests/fixtures): no request leaves the machine."""

import dagster as dg
import duckdb

from phl_data_commons.defs.phila import arcgis, carto, shooting_victims


def test_arcgis_layer_pages_until_the_flag_is_gone(arcgis_layer, data_root, instance):
    result = dg.materialize([arcgis.phila_arcgis], selection=[dg.AssetKey(["phila", "council_districts_2024"])], instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.metadata["rows"].value == 10
    pages = [c for c in arcgis_layer.calls if "resultOffset" in c.request.url]
    assert len(pages) == 3  # 4 + 4 + 2: the last page has no exceededTransferLimit
    rows = duckdb.sql(f"select * from '{data_root}/raw/phila/council_districts_2024/rows/*.parquet'")
    assert "geometry" in rows.columns and "shape_area" in rows.columns and "shape__area" not in rows.columns
    geom = rows.fetchall()[0][rows.columns.index("geometry")]
    assert geom.startswith('{"type":"Polygon"')


def test_carto_table_lands_typed_columns(carto_sql, data_root, instance):
    result = dg.materialize([carto.phila_carto], selection=[dg.AssetKey(["phila", "polling_places"])], instance=instance)
    assert result.success
    rows = duckdb.sql(f"select * from '{data_root}/raw/phila/polling_places/rows/*.parquet'")
    assert "the_geom_webmercator" not in rows.columns and "geometry" in rows.columns


def test_a_year_of_shooting_victims_lands_in_its_own_table(carto_sql, data_root, instance):
    result = dg.materialize([shooting_victims.shooting_victims], partition_key="2024", instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.metadata["rows"].value == 7
    assert mat.materialization.metadata["source_count"].value == 7
    cols = duckdb.sql(f"select * from '{data_root}/raw/phila/shooting_victims/rows_2024/*.parquet'").columns
    assert "datex" in cols and "the_geom_webmercator" not in cols and "geometry" in cols
    sql = [c.request.url for c in carto_sql.calls if "OFFSET" in c.request.url]
    assert len(sql) == 1 and "date_+%3E%3D+%272024-01-01%27" in sql[0]
