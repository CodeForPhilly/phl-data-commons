"""A year-partitioned log never shrinks: a new build of a year with fewer rows than the year
already published (or none) fails, before the published file is touched."""

import json

import dagster as dg
import pytest

from phl_data_commons.defs.phila.carto import phila_carto
from phl_data_commons.lib import config, publish
from phl_data_commons.lib.store import LocalStore

from .test_publish import DAY1, DAY2, build, item

STAGING = "stg_phila__shooting_victims"
[NEVER_SHRINK] = [c for c in phila_carto.asset_checks
                  if dg.AssetCheckKey(dg.AssetKey(STAGING), "partitions_never_shrink") in c.check_keys]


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


def test_an_empty_year_folder_left_by_an_earlier_build_counts_as_missing(tmp_path, monkeypatch):
    b = yearly(tmp_path, monkeypatch, {"2024": [A, B]})
    (b / "year=2025").mkdir()
    assert publish.built_counts(b) == {"2024": 2}
    assert publish.shrinkage({"2024": 2, "2025": 1}, publish.built_counts(b)) == {"2025": (1, 0)}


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


def test_the_blocking_check_stops_the_publish_step_in_the_same_run(data_root, monkeypatch, instance):
    """The check on the staging model fails, so the step downstream of it never runs."""
    public = data_root / "public"
    monkeypatch.setenv("PDC_PUBLIC_URL", str(public))
    store = LocalStore(public)
    shootings = publish.Item(id="shooting_victims", title="Shooting Victims", topic="public_safety",
                             description="d", columns={}, yearly=True)
    publish.publish(shootings, yearly(data_root, monkeypatch, {"2024": [A, B]}), store, now=DAY1)
    con = publish.connect()

    @dg.asset(key=STAGING)
    def staging():  # stands in for the dbt model: rebuilds the year with one row fewer
        publish.shutil.rmtree(config.build_root() / STAGING, ignore_errors=True)
        build(con, config.build_root() / STAGING / "year=2024" / "data_0.parquet", [A])

    published = []

    @dg.asset(key=["published", "shooting_victims"], deps=[staging])
    def publish_shootings():
        published.append(True)

    result = dg.materialize([staging, publish_shootings, NEVER_SHRINK], raise_on_error=False, instance=instance)
    evals = result.get_asset_check_evaluations()
    assert [e.check_name for e in evals] == ["partitions_never_shrink"] and not evals[0].passed
    assert published == []
    doc = json.loads(store.read_text("public_safety/shooting_victims/collection.json"))
    assert doc["assets"]["shooting_victims-2024"]["table:row_count"] == 2


def test_the_blocking_check_also_stops_the_marts_built_from_the_shrunk_table(data_root, monkeypatch, instance):
    """Only some years loaded: dbt builds the staging model and a mart from fewer rows. The check
    fails, and neither the table nor the mart is published: both stay byte for byte as they were."""
    from phl_data_commons.defs.published import published_asset

    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    monkeypatch.setenv("PDC_PUBLIC_URL", str(data_root / "public"))
    store, con = LocalStore(data_root / "public"), publish.connect()
    common = {"source_page": None, "update_frequency": None, "geometry": True, "snapshots": None, "columns": {},
              "description": "d", "staging": [STAGING]}
    table = {**common, "id": "shooting_victims", "topic": "public_safety", "title": "T", "model": STAGING,
             "by_year": True}
    mart = {**common, "id": "a_mart", "topic": "indicators", "title": "M", "model": "a_mart", "by_year": False}
    publish.publish(publish.Item(id="shooting_victims", title="T", topic="public_safety", description="d",
                                 columns={}, yearly=True),
                    yearly(data_root, monkeypatch, {"2024": [A, B], "2025": [C]}), store, now=DAY1)
    build(con, data_root / "mart.parquet", [A, B, C])
    publish.publish(publish.Item(id="a_mart", title="M", topic="indicators", description="d", columns={}),
                    data_root / "mart.parquet", store, now=DAY1)
    before = published_state(data_root / "public")

    # One step builds both, as dbt build does: the mart is built before the check can run.
    @dg.multi_asset(specs=[dg.AssetSpec(STAGING), dg.AssetSpec("a_mart", deps=[STAGING])])
    def dbt_build():  # 2025 not loaded yet: the staging build has 2024 only, and the mart follows it
        publish.shutil.rmtree(config.build_root() / STAGING, ignore_errors=True)
        build(con, config.build_root() / STAGING / "year=2024" / "data_0.parquet", [A, B])
        build(con, config.build_root() / "a_mart.parquet", [A, B])
        yield dg.MaterializeResult(asset_key=STAGING)
        yield dg.MaterializeResult(asset_key="a_mart")

    assets = [dbt_build, published_asset(dg.AssetKey(STAGING), table, {}),
              published_asset(dg.AssetKey("a_mart"), mart, {}), NEVER_SHRINK]
    result = dg.materialize(assets, raise_on_error=False, instance=instance)
    [check] = [e for e in result.get_asset_check_evaluations() if e.check_name == "partitions_never_shrink"]
    assert not check.passed
    assert published_state(data_root / "public") == before
