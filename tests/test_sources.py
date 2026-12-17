import duckdb

from phl_data_commons.lib import sources
from phl_data_commons.lib.config import Dataset
from phl_data_commons.lib.land import land

DISTRICTS = Dataset(
    id="council_districts_2024", title="City Council Districts (2024)", topic="boundaries", source="arcgis",
    kind="layer", update_frequency="as needed", frequency_source="https://example.org", min_days=1,
    url="https://services.arcgis.com/fLeGjb7u4uXqeF9q/arcgis/rest/services/Council_Districts_2024/FeatureServer/0",
)
SHOOTINGS = Dataset(
    id="shooting_victims", title="Shooting Victims", topic="public_safety", source="carto", kind="layer",
    update_frequency="not stated", frequency_source="https://example.org", min_days=7,
    table="shootings", mode="yearly", date_col="date_",
)


def test_arcgis_probe_reads_fields_count_and_edit_time(arcgis):
    p = sources.probe(DISTRICTS)
    assert p.count == 10
    assert p.edited and p.edited.startswith("20")
    names = [f.name for f in p.fields]
    # ArcGIS's Shape__Area keeps one name for both the hint and the data
    assert "district_num" in names and "shape_area" in names
    assert p.object_id_field == "objectid"


def test_arcgis_layer_pages_until_the_flag_is_gone(arcgis, data_root):
    result = land(DISTRICTS, sources.probe(DISTRICTS))
    assert result.rows == 10
    page_calls = [c for c in arcgis.calls if "resultOffset" in c.request.url]
    assert len(page_calls) == 3  # 4 + 4 + 2: the last page has no exceededTransferLimit
    rows = duckdb.sql(f"select * from '{data_root}/raw/council_districts_2024/rows/*.parquet'")
    cols = rows.columns
    assert "geometry" in cols and "shape_area" in cols and "shape__area" not in cols
    geom = duckdb.sql(f"select geometry from '{data_root}/raw/council_districts_2024/rows/*.parquet' limit 1").fetchall()[0][0]
    assert geom.startswith('{"type":"Polygon"')


def test_carto_probe_counts_rows_per_year(carto):
    p = sources.probe(SHOOTINGS)
    assert p.count == 18124 and p.edited is None
    assert p.years == {"2024": 7, "2025": 955}
    assert "the_geom" not in [f.name for f in p.fields]


def test_carto_year_partition_lands_in_its_own_table(carto, data_root, monkeypatch):
    monkeypatch.setattr(sources, "PAGE_SIZE", 5)
    result = land(SHOOTINGS, sources.probe(SHOOTINGS), "2024")
    assert result.rows == 7 and result.table == "rows_2024"
    sql = [c.request.url for c in carto.calls if "OFFSET" in c.request.url]
    assert len(sql) == 2  # 5 + 2
    cols = duckdb.sql(f"select * from '{data_root}/raw/shooting_victims/rows_2024/*.parquet'").columns
    assert "datex" in cols and "the_geom_webmercator" not in cols and "geometry" in cols


def test_year_filter():
    assert sources.year_filter("date_", "2024") == "date_ >= '2024-01-01' AND date_ < '2025-01-01'"
    assert sources.year_filter("date_", "__HIVE_DEFAULT_PARTITION__") == "date_ IS NULL"
