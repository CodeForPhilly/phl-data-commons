"""What the nightly schedules decide, from probe results given directly (no network)."""

from datetime import UTC, datetime, timedelta

import dagster as dg

from phl_data_commons.components.dataset_collection import plan_refresh, plan_years, raw_key
from phl_data_commons.lib.config import Dataset
from phl_data_commons.lib.sources import Probe

NOW = datetime(2026, 12, 17, 9, 0, tzinfo=UTC)
WARDS = Dataset(id="political_wards", title="Wards", topic="boundaries", source="arcgis", kind="layer",
                update_frequency="unstated", frequency_source="https://example.org", min_days=7, url="https://x/0")
SHOOTINGS = Dataset(id="shooting_victims", title="Shootings", topic="public_safety", source="carto", kind="layer",
                    update_frequency="not stated", frequency_source="https://example.org", min_days=7,
                    table="shootings", mode="yearly", date_col="date_")


def loaded(instance, key, partition=None, **metadata):
    """Record a load as the raw asset would, with the metadata the schedule reads."""
    instance.report_runless_asset_event(dg.AssetMaterialization(asset_key=key, partition=partition, metadata=metadata))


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
        res = plan_refresh(instance, [WARDS], [], NOW, probes={"political_wards": Probe(count=66, edited="2026-01-01")})
        assert isinstance(res, dg.SkipReason)


def test_changed_source_waits_for_min_days():
    with dg.instance_for_test() as instance:
        loaded(instance, raw_key(WARDS), source_version="2026-01-01:66")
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
