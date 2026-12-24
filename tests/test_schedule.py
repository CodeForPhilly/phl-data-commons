"""Which years of shooting victims the nightly years schedule reloads (no network: the per-year
counts are given directly)."""

from datetime import UTC, datetime, timedelta

import dagster as dg

from phl_data_commons.defs.phila import shooting_victims as sv

# The materializations below are recorded at the real current time, so the schedule runs at it too.
NOW = datetime.now(UTC)


def loaded(instance, year: str, count: int):
    instance.report_runless_asset_event(dg.AssetMaterialization(
        asset_key=sv.KEY, partition=year, metadata={"source_count": count}))


def due(instance, monkeypatch, counts: dict[str, int], now: datetime = NOW) -> list[str]:
    monkeypatch.setattr(sv, "counts_by_year", lambda: counts)
    ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=now)
    return sorted(r.partition_key for r in sv.nightly_shooting_victims_years(ctx) or [])


def test_years_never_loaded_are_due(monkeypatch):
    with dg.instance_for_test() as instance:
        assert due(instance, monkeypatch, {"2024": 7, "2025": 9, sv.NO_DATE: 1}) == ["2024", "2025", sv.NO_DATE]


def test_a_changed_count_is_due_and_an_unchanged_one_waits_a_week(monkeypatch):
    with dg.instance_for_test() as instance:
        for year, n in [("2023", 5), ("2024", 7), ("2025", 9), (sv.NO_DATE, 1)]:
            loaded(instance, year, n)
        counts = {"2023": 5, "2024": 7, "2025": 10, sv.NO_DATE: 1}
        assert due(instance, monkeypatch, counts) == ["2025"]  # its count changed
        # a week later the two newest years are read again even when their counts are the same
        assert due(instance, monkeypatch, {**counts, "2025": 9}, NOW + timedelta(days=8)) == ["2024", "2025"]


def test_run_keys_are_per_year_and_day(monkeypatch):
    monkeypatch.setattr(sv, "counts_by_year", lambda: {"2025": 9})
    with dg.instance_for_test() as instance:
        ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=NOW)
        [req] = list(sv.nightly_shooting_victims_years(ctx))
        assert req.run_key == f"shooting_victims-2025-{NOW:%Y-%m-%d}"
