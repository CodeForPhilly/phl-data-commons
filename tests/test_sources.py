"""The loaders, against recorded responses (tests/fixtures): no request leaves the machine."""

from datetime import date
from pathlib import Path

import dagster as dg
import duckdb
import responses

from phl_data_commons.defs.phila import arcgis, carto, shooting_victims
from phl_data_commons.defs.share_food_program import food_sites
from phl_data_commons.defs.sharing_excess import distribution_events

FIXTURES = Path(__file__).parent / "fixtures"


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


def test_share_food_program_lands_approved_markers_without_free_text(data_root, instance):
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, food_sites.URL, body=(FIXTURES / "share_food_program_features.json").read_text())
        result = dg.materialize([food_sites.food_sites], instance=instance)
    assert result.success
    [mat] = result.get_asset_materialization_events()
    assert mat.materialization.metadata["rows"].value == 2  # the third marker is not approved
    rows = duckdb.sql(f"select * from '{data_root}/raw/share_food_program/food_sites/rows/*.parquet' order by id")
    assert "description" not in rows.columns  # free text that can name a person
    first, second = (dict(zip(rows.columns, r, strict=True)) for r in rows.fetchall())
    assert first["id"] == 85 and first["open_days"] == "Wednesday, Saturday" and first["category_ids"] == "5,8"
    assert first["service_area"] == "City of Philadelphia" and first["visit_frequency"] == "Once per distribution"
    assert isinstance(first["lat"], float) and isinstance(first["lng"], float)
    assert second["title"].startswith("Haws Avenue Food Pantry & ") and second["service_area"] is None
    assert second["open_days"] == "Monday, Tuesday, Saturday, Sunday"


def test_sharing_excess_expands_repeating_events_into_occurrences():
    rows = distribution_events.occurrences((FIXTURES / "sharing_excess_calendar.ics").read_bytes(), date(2026, 12, 19))
    assert all("description" not in r for r in rows)  # free text that has named volunteers
    by_uid = {}
    for r in rows:
        by_uid.setdefault(r["uid"], []).append(r)
    weekly = [(r["start_at"].isoformat(), r["summary"]) for r in by_uid["weekly0001@google.com"]]
    assert weekly == [  # 12-19 is excluded (EXDATE); 12-12 was moved an hour later on its own
        ("2026-12-05T17:00:00+00:00", "Carroll Park Pop-Up"),
        ("2026-12-12T18:00:00+00:00", "Carroll Park Pop-Up (one hour later)"),
        ("2026-12-26T17:00:00+00:00", "Carroll Park Pop-Up")]
    assert {r["rrule"] for r in by_uid["weekly0001@google.com"]} == {"FREQ=WEEKLY;UNTIL=20261227T045959Z;BYDAY=SA"}
    monthly = by_uid["monthly0001@google.com"]  # no end date: expanded up to a year after the load day
    assert len(monthly) == 13 and monthly[-1]["start_at"].isoformat() == "2027-11-27T17:00:00+00:00"
    assert monthly[5]["start_at"].isoformat() == "2027-04-24T16:00:00+00:00"  # 12 pm in Philadelphia, EDT
    [single] = by_uid["single0001@google.com"]
    assert single["rrule"] is None and single["location"].startswith("Malcolm X Memorial Park, 5200 Larchwood Ave")
    [allday] = by_uid["allday0001@google.com"]
    assert allday["all_day"] and allday["start_at"].isoformat() == "2027-01-01T05:00:00+00:00"


def test_sharing_excess_lands_one_row_per_occurrence(data_root, instance):
    with responses.RequestsMock() as rsps:
        rsps.add(responses.GET, distribution_events.URL, body=(FIXTURES / "sharing_excess_calendar.ics").read_bytes())
        result = dg.materialize([distribution_events.distribution_events], instance=instance)
    assert result.success
    rows = duckdb.sql(f"select * from '{data_root}/raw/sharing_excess/distribution_events/rows/*.parquet'")
    assert "description" not in rows.columns
    [(n, distinct)] = duckdb.sql("select count(*), count(distinct (uid, start_at)) from rows").fetchall()
    assert n == distinct and n >= 6  # the repeating event with no end grows with the load day
    types = dict(duckdb.sql(f"select column_name, column_type from (describe select * from "
                            f"'{data_root}/raw/sharing_excess/distribution_events/rows/*.parquet')").fetchall())
    assert types["start_at"] == types["end_at"] == "TIMESTAMP WITH TIME ZONE"
