"""A year-partitioned log never shrinks: a new build of a year with fewer rows than the year
already published (or none) fails, before the published file is touched."""

import json

import dagster as dg
import pytest

from phl_data_commons.components import dataset_collection as dc
from phl_data_commons.lib import config, publish
from phl_data_commons.lib.store import LocalStore

from .test_publish import DAY1, DAY2, build, item


def yearly(tmp_path, monkeypatch, years: dict[str, list]):
    """Build a yearly item's dbt-style partitions: year=<YYYY>/data_0.parquet per year given."""
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    publish.shutil.rmtree(b, ignore_errors=True)
    for year, rows in years.items():
        build(con, b / f"year={year}" / "data_0.parquet", rows)
    return b


def published_state(folder):
    return {p.relative_to(folder).as_posix(): p.read_bytes() for p in sorted(folder.rglob("*")) if p.is_file()}


A, B, C = (1, "a", -75.16), (2, "b", -75.15), (3, "c", -75.14)


def test_shrinkage_rule():
    assert publish.shrinkage({"2024": 2}, {"2024": 2}) == {}  # equal
    assert publish.shrinkage({"2024": 2}, {"2024": 3, "2025": 1}) == {}  # growth, and a new year
    assert publish.shrinkage({"2024": 2}, {"2024": 1}) == {"2024": (2, 1)}  # decrease
    assert publish.shrinkage({"2024": 2}, {}) == {"2024": (2, 0)}  # empty: the year is gone
    assert publish.shrinkage({"2024": 100}, {"2024": 99}, tolerance=0.01) == {}
    assert publish.shrinkage({"2024": 100}, {"2024": 98}, tolerance=0.01) == {"2024": (100, 98)}
    assert publish.shrinkage({"2024": 5}, {"2024": 0}, tolerance=0.5) == {"2024": (5, 0)}
    with pytest.raises(ValueError):
        publish.shrinkage({}, {}, tolerance=1)


def test_equal_count_publishes(tmp_path, monkeypatch):
    store = LocalStore(tmp_path / "public")
    publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, {"2024": [A, B]}), store, now=DAY1)
    # the same number of rows, one of them revised in place
    res = publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, {"2024": [A, C]}), store, now=DAY2)
    assert res.changed == ["2024"] and res.rows == 2


def test_growth_publishes(tmp_path, monkeypatch):
    store = LocalStore(tmp_path / "public")
    publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, {"2024": [A]}), store, now=DAY1)
    res = publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, {"2024": [A, B], "2025": [C]}),
                          store, now=DAY2)
    assert res.changed == ["2024", "2025"] and res.rows == 3


@pytest.mark.parametrize("years", [
    {"2024": [A], "2025": [C]},  # 2024 lost a row
    {"2025": [C]},  # 2024 came back empty, so dbt wrote no folder for it
    {},  # the whole load came back empty
], ids=["decrease", "year-empty", "all-empty"])
def test_a_shrunk_year_fails_and_leaves_the_published_files_untouched(tmp_path, monkeypatch, years):
    store = LocalStore(tmp_path / "public")
    publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, {"2024": [A, B], "2025": [C]}), store, now=DAY1)
    folder = tmp_path / "public" / "transportation" / "stops"
    before = published_state(folder)
    with pytest.raises(publish.PartitionShrank, match="2024: 2 published"):
        publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, years), store, now=DAY2)
    assert published_state(folder) == before


def test_tolerance_lets_a_year_lose_that_share(tmp_path, monkeypatch):
    store = LocalStore(tmp_path / "public")
    publish.publish(item(yearly=True), yearly(tmp_path, monkeypatch, {"2024": [A, B]}), store, now=DAY1)
    res = publish.publish(item(yearly=True, shrink_tolerance=0.5), yearly(tmp_path, monkeypatch, {"2024": [A]}),
                          store, now=DAY2)
    assert res.changed == ["2024"] and res.rows == 1


def test_the_blocking_check_stops_the_publish_step_in_the_same_run(data_root, monkeypatch):
    """The check on the staging model fails, so the step downstream of it never runs."""
    public = data_root / "public"
    monkeypatch.setenv("PDC_PUBLIC_URL", str(public))
    d = config.Dataset(id="stops", title="Stops", topic="transportation", source="carto", kind="layer",
                       update_frequency="daily", frequency_source="u", min_days=1, table="stops",
                       mode="yearly", date_col="d")
    store = LocalStore(public)
    publish.publish(item(yearly=True), yearly(data_root, monkeypatch, {"2024": [A, B]}), store, now=DAY1)
    con = publish.connect()

    @dg.asset(key=dc.stg_key("stg_stops"))
    def stg_stops():  # stands in for the dbt model: rebuilds the year with one row fewer
        publish.shutil.rmtree(config.build_root() / "stg_stops", ignore_errors=True)
        build(con, config.build_root() / "stg_stops" / "year=2024" / "data_0.parquet", [A])

    published = []

    @dg.asset(key=dc.published_key("stops"), deps=[stg_stops])
    def publish_stops():
        published.append(True)

    check = dc._shrink_check(d, 0.0)
    result = dg.materialize([stg_stops, publish_stops, check], raise_on_error=False)
    evals = result.get_asset_check_evaluations()
    assert [e.check_name for e in evals] == [dc.SHRINK_CHECK] and not evals[0].passed
    assert published == []
    doc = json.loads(store.read_text("transportation/stops/collection.json"))
    assert doc["assets"]["stops-2024"]["table:row_count"] == 2
