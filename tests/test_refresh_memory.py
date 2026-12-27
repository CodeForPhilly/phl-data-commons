"""The refresh holds one table's files at a time, not the lake: the dbt step builds in batches, copies
in only what a batch reads, parks what it built and removes the copies; dlt keeps no second copy of
what it loaded; a table with no rows yet is reported as not built instead of failing the build; the
publish step keeps one year's file at a time."""

import json
import shutil
from pathlib import Path

import dagster as dg
import duckdb
import pytest

from phl_data_commons.components import staged_dbt
from phl_data_commons.defs.phila.carto import phila_carto
from phl_data_commons.lib import config, land, publish
from phl_data_commons.lib import work as built
from phl_data_commons.lib.store import LocalStore

from .test_publish import DAY1, build, item
from .test_sources import loader

MANIFEST = json.loads((config.DBT_DIR / "target" / "manifest.json").read_text())


def model(name, parents=(), by_year=False):
    return {f"model.p.{name}": {"name": name, "resource_type": "model", "depends_on": {"nodes": [f"model.p.{p}" for p in parents]},
                                "config": {"options": {"partition_by": "year"} if by_year else {}}}}


def test_staging_models_go_in_batches_of_a_bounded_size_and_everything_built_from_them_last():
    nodes = {**model("stg_a__big"), **model("stg_a__x"), **model("stg_a__y"), **model("stg_a__z"),
             **model("stg_a__empty"), **model("mart", ["stg_a__big", "stg_a__x"]), **model("mart2", ["mart"]),
             **model("from_empty", ["stg_a__empty", "stg_a__x"])}
    sizes = {"a/big": 900, "a/x": 60, "a/y": 50, "a/z": 45, "a/empty": 0}
    batches, skipped = staged_dbt.plan_batches({"nodes": nodes}, sorted(n["name"] for n in nodes.values()), sizes, budget=100)
    assert batches == [["stg_a__big"], ["stg_a__x"], ["stg_a__y", "stg_a__z"], ["mart", "mart2"]]
    assert skipped == {"stg_a__empty": "no rows landed yet under raw/a/empty/",
                       "from_empty": "built from stg_a__empty, which is not built"}


def test_every_model_of_the_project_is_planned_once_and_the_marts_come_after_their_sources():
    names = sorted(staged_dbt.models_by_name(MANIFEST))
    sizes = {staged_dbt.raw_path(n): 1 for n in names if staged_dbt.raw_path(n)}
    batches, skipped = staged_dbt.plan_batches(MANIFEST, names, sizes)
    planned = [m for b in batches for m in b]
    assert sorted(planned) == names and not skipped
    assert all(staged_dbt.raw_path(m) for b in batches[:-1] for m in b)  # staging first
    assert not any(staged_dbt.raw_path(m) for m in batches[-1])  # then marts and history


def test_work_parks_a_built_file_and_a_by_year_folder_and_fetches_them_back(tmp_path):
    local, remote = tmp_path / "build", tmp_path / "work"
    (local / "m" / "year=2024").mkdir(parents=True)
    (local / "m" / "year=2024" / "data_0.parquet").write_bytes(b"y")
    (local / "f.parquet").write_bytes(b"f")
    w = built.Work("run-1", url=str(remote), local=local)
    assert w.park("m") == 1 and w.park("f.parquet") == 1
    assert not (local / "m").exists() and not (local / "f.parquet").exists()  # out of the run's memory
    assert (remote / "run-1" / "m" / "year=2024" / "data_0.parquet").exists()
    assert w.fetch("m") == local / "m" and (local / "m" / "year=2024" / "data_0.parquet").read_bytes() == b"y"
    assert w.fetch("missing.parquet") is None
    w.release("m")
    assert not (local / "m").exists() and (remote / "run-1" / "m").exists()
    w.discard("m")
    assert not (remote / "run-1" / "m").exists() and (remote / "run-1" / "f.parquet").exists()


def test_without_a_work_store_built_files_stay_where_dbt_wrote_them(tmp_path, monkeypatch):
    monkeypatch.delenv("PDC_WORK_URL", raising=False)
    monkeypatch.delenv("DAGSTER_LOGS_BUCKET", raising=False)
    (tmp_path / "f.parquet").write_bytes(b"f")
    w = built.Work("run-1", local=tmp_path)
    assert w.park("f.parquet") == 0 and w.fetch("f.parquet") == tmp_path / "f.parquet"
    w.release("f.parquet")
    w.discard("f.parquet")
    assert (tmp_path / "f.parquet").exists()


def test_deployed_the_work_store_is_a_folder_of_the_logs_bucket(monkeypatch):
    monkeypatch.delenv("PDC_WORK_URL", raising=False)
    monkeypatch.setenv("DAGSTER_LOGS_BUCKET", "some-logs-bucket")
    assert config.work_url() == "gs://some-logs-bucket/pdc-work"
    monkeypatch.setenv("PDC_WORK_URL", "/elsewhere")
    assert config.work_url() == "/elsewhere"


def test_dlt_keeps_no_copy_of_what_it_loaded(data_root):
    p = land.pipeline("test", "t")
    p.run([{"a": i} for i in range(10)], table_name="rows", write_disposition="replace", loader_file_format="parquet")
    assert list((data_root / "raw" / "test" / "t" / "rows").glob("*.parquet"))  # landed
    assert not list((data_root / ".dlt").rglob("*.parquet"))  # and not kept a second time


def test_publishing_by_year_keeps_one_years_file_at_a_time(tmp_path, monkeypatch):
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    for year in ("2023", "2024", "2025"):
        build(con, b / f"year={year}" / "data_0.parquet", [(1, "a", -75.16), (2, year, -75.15)])
    store = LocalStore(tmp_path / "public")
    held = []
    put = store.put_file

    def counting_put(local, rel):
        held.append(len(list(Path(local).parents[1].rglob("*.parquet"))) if "year=" in rel else 0)
        put(local, rel)

    monkeypatch.setattr(store, "put_file", counting_put)
    res = publish.publish(item(yearly=True), b, store, now=DAY1)
    assert res.changed == ["2023", "2024", "2025"] and max(held) == 1


@pytest.fixture
def deployed_like(data_root, tmp_path, monkeypatch):
    """Raw rows landed somewhere other than the folder dbt reads (as in the bucket), and a work store."""
    landing, work = tmp_path / "landing", tmp_path / "work"
    monkeypatch.setenv("PDC_RAW_URL", landing.as_uri())
    monkeypatch.setenv("PDC_WORK_URL", str(work))
    monkeypatch.setenv("PDC_PUBLIC_URL", str(tmp_path / "public"))
    return landing, work


def test_the_dbt_step_builds_parks_and_cleans_up_and_reports_a_table_with_no_rows(carto_sql, deployed_like, data_root,
                                                                                   instance):
    """Shooting victims has one year landed, crime incidents none. The step builds the first, parks
    it and leaves no raw copy or built file behind; the second is reported as not built, and the step
    succeeds."""
    from phl_data_commons.definitions import defs

    landing, work = deployed_like
    assert dg.materialize([loader(phila_carto, ["phila", "shooting_victims"])], partition_key="2024",
                          instance=instance).success
    assert list((landing / "phila" / "shooting_victims").rglob("*.parquet"))
    job = defs.get_implicit_global_asset_job_def()
    keys = [dg.AssetKey("stg_phila__shooting_victims"), dg.AssetKey("stg_phila__crime_incidents")]
    result = job.execute_in_process(instance=instance, asset_selection=keys, raise_on_error=False)
    assert result.success
    mats = {e.asset_key.path[-1]: e.materialization for e in result.get_asset_materialization_events()}
    assert set(mats) == {"stg_phila__shooting_victims", "stg_phila__crime_incidents"}
    assert staged_dbt.NOT_BUILT in mats["stg_phila__crime_incidents"].metadata
    assert staged_dbt.NOT_BUILT not in mats["stg_phila__shooting_victims"].metadata
    [run_dir] = list(work.iterdir())
    parked = run_dir / "stg_phila__shooting_victims" / "year=2024"
    assert duckdb.sql(f"select count(*) from '{parked}/*.parquet'").fetchall() == [(7,)]
    assert not (data_root / "build" / "stg_phila__shooting_victims").exists()  # parked, not held
    assert not (data_root / "raw" / "phila" / "shooting_victims").exists()  # the copy is gone
    # its view in the dbt database still lists its columns (the column test and the docs page read them)
    con = duckdb.connect(str(data_root / "warehouse.duckdb"))
    con.execute("load spatial")
    cols = con.execute("select column_name from information_schema.columns "
                       "where table_name = 'stg_phila__shooting_victims'").fetchall()
    assert ("year",) in cols and ("geometry",) in cols and con.execute(
        "select count(*) from stg_phila__shooting_victims").fetchall() == [(0,)]
    con.close()
    # the model was written straight from its query: no table of its rows in the dbt database
    logs = [*config.DBT_DIR.glob("target/*/dbt.log"), *(config.REPO_ROOT / "src").glob("**/target/*/dbt.log")]
    log = max(logs, key=lambda f: f.stat().st_mtime).read_text()
    assert 'create or replace view \\"warehouse\\".\\"main\\".\\"stg_phila__shooting_victims__dbt_tmp' in log
    assert 'create table' not in log.replace("\\n", " ")
    assert "partition_by year, format parquet, overwrite true" in log.replace("\\n", " ")  # written year by year
    shutil.rmtree(run_dir)


def test_a_table_not_built_publishes_nothing_and_the_catalog_still_runs(data_root, monkeypatch, instance):
    from phl_data_commons.defs.published import published_asset

    monkeypatch.setenv("PDC_PUBLIC_URL", str(data_root / "public"))
    p = {"id": "crime_incidents", "topic": "public_safety", "title": "Crime", "model": "stg_phila__crime_incidents",
         "by_year": True, "geometry": True, "snapshots": None, "columns": {}, "description": "d",
         "staging": ["stg_phila__crime_incidents"], "source_page": None, "update_frequency": None}

    @dg.asset(key="stg_phila__crime_incidents")
    def staging():  # stands in for the dbt step, which reports the model as not built
        return dg.MaterializeResult(metadata={staged_dbt.NOT_BUILT: "no rows landed yet"})

    pub = published_asset(dg.AssetKey("stg_phila__crime_incidents"), p, {})

    @dg.asset(key=["published", "catalog"], deps=[dg.AssetKey(["published", "crime_incidents"])])
    def catalog():
        return dg.MaterializeResult(metadata={"ran": True})

    result = dg.materialize([staging, pub, catalog], instance=instance)
    assert result.success
    mats = {tuple(e.asset_key.path): e.materialization.metadata for e in result.get_asset_materialization_events()}
    assert mats[("published", "crime_incidents")]["published"].value.startswith("nothing")
    assert ("published", "catalog") in mats
    assert not (data_root / "public" / "public_safety").exists()


def test_every_step_that_holds_a_tables_files_is_tagged_to_run_alone():
    from phl_data_commons.definitions import defs

    repo = defs.get_repository_def()
    plan = repo.get_job("refresh")
    tagged = {n.name for n in plan.graph.node_dict.values() if n.definition.tags.get("pdc/memory") == "table"}
    publishes = {n for n in plan.graph.node_dict if n.startswith("publish_")}
    assert publishes and publishes <= tagged
    assert {"dbt_build", "dbt_history"} <= tagged
    assert {n for n in plan.graph.node_dict if n.endswith("partitions_never_shrink")} <= tagged
    assert not {n for n in tagged if n.endswith(("_arcgis", "_carto"))}  # the loads are not held back


def test_a_year_whose_geometries_are_all_null_still_publishes(tmp_path, monkeypatch):
    """DuckDB writes such a year's file without its GeoParquet metadata (its geometry reads back as
    bytes); publishing reads it as a geometry again instead of failing."""
    monkeypatch.setattr(publish.shutil, "which", lambda _: None)
    con = publish.connect()
    b = tmp_path / "build" / "stg_stops"
    build(con, b / "year=2024" / "data_0.parquet", [(1, "a", -75.16)])
    null_year = b / f"year={config.NULL_YEAR}" / "data_0.parquet"
    null_year.parent.mkdir(parents=True)
    con.execute(f"copy (select 2::bigint as id, 'b' as name, null::geometry as geometry) to '{null_year}' (format parquet)")
    assert con.execute(f"select column_type from (describe select geometry from '{null_year}')").fetchall() == [("BLOB",)]
    res = publish.publish(item(yearly=True), b, LocalStore(tmp_path / "public"), now=DAY1)
    assert sorted(res.changed) == sorted(["2024", config.NULL_YEAR]) and res.null_geometries == 1
