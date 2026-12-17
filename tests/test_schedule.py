"""What the nightly schedules decide, from probe results given directly (no network)."""

from datetime import UTC, datetime, timedelta

import dagster as dg

from phl_data_commons.components.dataset_collection import (
    CODE_VERSION_TAG,
    DOCS_KEY,
    plan_refresh,
    plan_years,
    published_key,
    raw_key,
    stg_key,
)
from phl_data_commons.lib.config import Dataset
from phl_data_commons.lib.sources import Probe

NOW = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
WARDS = Dataset(id="political_wards", title="Wards", topic="boundaries", source="arcgis", kind="layer",
                update_frequency="unstated", frequency_source="https://example.org", min_days=7, url="https://x/0")
SHOOTINGS = Dataset(id="shooting_victims", title="Shootings", topic="public_safety", source="carto", kind="layer",
                    update_frequency="not stated", frequency_source="https://example.org", min_days=7,
                    table="shootings", mode="yearly", date_col="date_")


def loaded(instance, key, partition=None, tags=None, **metadata):
    """Record a load as the raw asset would, with the metadata the schedule reads."""
    instance.report_runless_asset_event(
        dg.AssetMaterialization(asset_key=key, partition=partition, metadata=metadata, tags=tags))


def built(instance, model: str, code_version: str):
    """Record a dbt model built at a code version, as dagster-dbt tags its materializations."""
    loaded(instance, stg_key(model), tags={CODE_VERSION_TAG: code_version})


def published(instance, name: str):
    loaded(instance, published_key(name))


def docs_published(instance, code_version: str = "d1"):
    """Record the docs page published at a code version (a digest of the dbt project's files)."""
    loaded(instance, DOCS_KEY, tags={CODE_VERSION_TAG: code_version})


def test_never_loaded_is_due():
    with dg.instance_for_test() as instance:
        req = plan_refresh(instance, [WARDS], [], NOW, probes={"political_wards": Probe(count=66, edited="2026-01-01")})
        assert isinstance(req, dg.RunRequest)
        assert raw_key(WARDS) in req.asset_selection
        assert dg.AssetKey(["published", "political_wards"]) in req.asset_selection
        assert dg.AssetKey(["published", "catalog"]) in req.asset_selection


def test_unchanged_source_is_skipped():
    with dg.instance_for_test() as instance:
        loaded(instance, raw_key(WARDS), source_version="2026-01-01:66")
        published(instance, "political_wards")
        docs_published(instance)
        res = plan_refresh(instance, [WARDS], [], NOW, probes={"political_wards": Probe(count=66, edited="2026-01-01")})
        assert isinstance(res, dg.SkipReason)


def test_changed_source_waits_for_min_days():
    with dg.instance_for_test() as instance:
        loaded(instance, raw_key(WARDS), source_version="2026-01-01:66")
        published(instance, "political_wards")
        docs_published(instance)
        probe = {"political_wards": Probe(count=67, edited="2026-12-16")}
        assert isinstance(plan_refresh(instance, [WARDS], [], datetime.now(UTC), probes=probe), dg.SkipReason)
        later = datetime.now(UTC) + timedelta(days=8)
        assert isinstance(plan_refresh(instance, [WARDS], [], later, probes=probe), dg.RunRequest)


def test_years_reload_when_their_count_changes():
    with dg.instance_for_test() as instance:
        for year, n in [("2024", 1111), ("2025", 955)]:
            loaded(instance, raw_key(SHOOTINGS), partition=year, source_count=n)
        probe = Probe(count=2067, edited=None, years={"2024": 1111, "2025": 956, "2026": 3})
        reqs = plan_years(instance, SHOOTINGS, NOW, probe)
        assert sorted(r.partition_key for r in reqs) == ["2025", "2026"]


def test_years_loaded_after_the_last_publish_trigger_a_refresh():
    with dg.instance_for_test() as instance:
        loaded(instance, raw_key(SHOOTINGS), partition="2025", source_count=955)
        req = plan_refresh(instance, [SHOOTINGS], ["district_year_indicators"], NOW, probes={})
        assert dg.AssetKey(["stg_shooting_victims"]) in req.asset_selection
        assert raw_key(SHOOTINGS) not in req.asset_selection  # partitions load in their own job
        assert dg.AssetKey(["published", "district_year_indicators"]) in req.asset_selection


# --- outputs behind the code: new marts, changed models -------------------------------------------

MART = "some_mart"
UNCHANGED = {"political_wards": Probe(count=66, edited="2026-01-01")}


def current(instance, versions):
    """Everything loaded, built at these code versions and published: nothing to do."""
    loaded(instance, raw_key(WARDS), source_version="2026-01-01:66")
    for key, version in versions.items():
        if key == DOCS_KEY:
            docs_published(instance, version)
        else:
            built(instance, key.path[-1], version)
    published(instance, "political_wards")
    published(instance, MART)
    if DOCS_KEY not in versions:
        docs_published(instance)


def test_nothing_changed_skips():
    versions = {stg_key("stg_political_wards"): "a1", stg_key(MART): "m1"}
    with dg.instance_for_test() as instance:
        current(instance, versions)
        res = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED, code_versions=versions)
        assert isinstance(res, dg.SkipReason)


def test_a_new_mart_runs():
    with dg.instance_for_test() as instance:
        loaded(instance, raw_key(WARDS), source_version="2026-01-01:66")
        published(instance, "political_wards")
        req = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED,
                           code_versions={stg_key(MART): "m1"})
        assert isinstance(req, dg.RunRequest)
        assert published_key(MART) in req.asset_selection and stg_key(MART) in req.asset_selection
        assert raw_key(WARDS) not in req.asset_selection  # the unchanged source is not reloaded
        assert "some_mart never published" in req.tags["pdc/refresh_reasons"]


def test_a_changed_mart_runs():
    with dg.instance_for_test() as instance:
        current(instance, {stg_key("stg_political_wards"): "a1", stg_key(MART): "m1"})
        req = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED,
                           code_versions={stg_key("stg_political_wards"): "a1", stg_key(MART): "m2"})
        assert isinstance(req, dg.RunRequest)
        assert published_key(MART) in req.asset_selection
        assert "some_mart code m1 -> m2" in req.tags["pdc/refresh_reasons"]


def test_a_second_evaluation_after_success_skips():
    old = {stg_key("stg_political_wards"): "a1", stg_key(MART): "m1"}
    new = {stg_key("stg_political_wards"): "a1", stg_key(MART): "m2"}
    with dg.instance_for_test() as instance:
        current(instance, old)
        first = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED, code_versions=new)
        assert isinstance(first, dg.RunRequest)
        # The run builds the mart at the new code version and publishes it.
        built(instance, MART, "m2")
        published(instance, MART)
        later = NOW + timedelta(hours=1)
        assert isinstance(plan_refresh(instance, [WARDS], [MART], later, probes=UNCHANGED, code_versions=new),
                          dg.SkipReason)


def test_run_keys_repeat_for_the_same_reasons_and_differ_for_new_ones():
    with dg.instance_for_test() as instance:
        current(instance, {stg_key(MART): "m1"})
        a = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED, code_versions={stg_key(MART): "m2"})
        again = plan_refresh(instance, [WARDS], [MART], NOW + timedelta(minutes=5), probes=UNCHANGED,
                             code_versions={stg_key(MART): "m2"})
        other = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED, code_versions={stg_key(MART): "m3"})
        next_day = plan_refresh(instance, [WARDS], [MART], NOW + timedelta(days=1), probes=UNCHANGED,
                                code_versions={stg_key(MART): "m2"})
        assert a.run_key == again.run_key  # a repeated tick does not start a second run
        assert a.run_key != other.run_key  # a different change the same day gets its own run
        assert a.run_key != next_day.run_key  # a failed run is asked for again the next day


def test_a_yearly_dataset_with_no_year_loaded_is_not_stale():
    with dg.instance_for_test() as instance:
        res = plan_refresh(instance, [SHOOTINGS], [], NOW, probes={})
        assert isinstance(res, dg.SkipReason)


# --- the docs page ------------------------------------------------------------------------------


def test_docs_never_published_runs_and_then_skips():
    versions = {stg_key(MART): "m1", DOCS_KEY: "d1"}
    with dg.instance_for_test() as instance:
        loaded(instance, raw_key(WARDS), source_version="2026-01-01:66")
        built(instance, MART, "m1")
        published(instance, "political_wards")
        published(instance, MART)
        req = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED, code_versions=versions)
        assert isinstance(req, dg.RunRequest)
        assert DOCS_KEY in req.asset_selection and stg_key(MART) in req.asset_selection
        assert req.tags["pdc/refresh_reasons"] == "published/docs never published"
        docs_published(instance, "d1")  # the run publishes it
        assert isinstance(plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED, code_versions=versions),
                          dg.SkipReason)


def test_descriptions_alone_changed_republish_the_docs():
    """A YAML-only change leaves every model's SQL checksum alone, but not the docs page's version."""
    with dg.instance_for_test() as instance:
        current(instance, {stg_key(MART): "m1", DOCS_KEY: "d1"})
        req = plan_refresh(instance, [WARDS], [MART], NOW, probes=UNCHANGED,
                           code_versions={stg_key(MART): "m1", DOCS_KEY: "d2"})
        assert isinstance(req, dg.RunRequest)
        assert req.tags["pdc/refresh_reasons"] == "published/docs code d1 -> d2"
        assert DOCS_KEY in req.asset_selection and stg_key(MART) in req.asset_selection
