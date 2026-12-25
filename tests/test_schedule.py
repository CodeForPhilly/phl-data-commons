"""Which years of a table loaded by year (shooting victims) its nightly years schedule reloads (no
network: the per-year counts are given directly)."""

from datetime import UTC, datetime, timedelta

import dagster as dg

from phl_data_commons.defs.phila.carto import phila_carto
from phl_data_commons.lib import carto

# The materializations below are recorded at the real current time, so the schedule runs at it too.
NOW = datetime.now(UTC)
KEY = dg.AssetKey(["phila", "shooting_victims"])
NO_DATE = carto.NO_DATE
SCHEDULE = next(s for s in phila_carto.schedules if s.name == "nightly_shooting_victims_years")


def loaded(instance, year: str, count: int):
    instance.report_runless_asset_event(dg.AssetMaterialization(
        asset_key=KEY, partition=year, metadata={"source_count": count}))


def due(instance, monkeypatch, counts: dict[str, int], now: datetime = NOW) -> list[str]:
    monkeypatch.setattr(carto, "counts_by_year", lambda config, t: {y: {"source_count": n} for y, n in counts.items()})
    ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=now)
    return sorted(r.partition_key for r in SCHEDULE(ctx) or [])


def test_years_never_loaded_are_due(monkeypatch):
    with dg.instance_for_test() as instance:
        assert due(instance, monkeypatch, {"2024": 7, "2025": 9, NO_DATE: 1}) == ["2024", "2025", NO_DATE]


def test_a_changed_count_is_due_and_an_unchanged_one_waits_a_week(monkeypatch):
    with dg.instance_for_test() as instance:
        for year, n in [("2023", 5), ("2024", 7), ("2025", 9), (NO_DATE, 1)]:
            loaded(instance, year, n)
        counts = {"2023": 5, "2024": 7, "2025": 10, NO_DATE: 1}
        assert due(instance, monkeypatch, counts) == ["2025"]  # its count changed
        # a week later the two newest years are read again even when their counts are the same
        assert due(instance, monkeypatch, {**counts, "2025": 9}, NOW + timedelta(days=8)) == ["2024", "2025"]


def test_run_keys_are_per_year_and_day(monkeypatch):
    monkeypatch.setattr(carto, "counts_by_year", lambda config, t: {"2025": {"source_count": 9}})
    with dg.instance_for_test() as instance:
        ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=NOW)
        [req] = list(SCHEDULE(ctx))
        assert req.run_key == f"shooting_victims-2025-{NOW:%Y-%m-%d}"


PERMITS = {"table": "permits", "name": "li_permits", "by_year": "permitissuedate", "first_year": 2007,
           "changed": "mostrecentinsp"}


def test_any_carto_table_can_load_by_year_from_one_line(tmp_path):
    """A by_year line gives the table its year partitions, its load job and its nightly schedule."""
    path = tmp_path / "carto_tables.yaml"
    path.write_text("sql_api: https://phl.carto.com/api/v2/sql\ntables:\n  - {table: polling_places}\n"
                    "  - {table: permits, name: test_permits, by_year: permitissuedate, first_year: 2007}\n")
    defs = carto.tables("phila", path)
    assets = {k: a for a in defs.assets for k in a.keys}
    years = assets[dg.AssetKey(["phila", "test_permits"])]
    keys = years.partitions_def.get_partition_keys()
    assert keys[0] == "2007" and keys[-2] == str(NOW.year) and keys[-1] == NO_DATE
    assert assets[dg.AssetKey(["phila", "polling_places"])].partitions_def is None
    assert [(s.name, s.job_name) for s in defs.schedules] == [("nightly_test_permits_years", "load_test_permits_years")]
    assert not defs.asset_checks  # no staging model for it yet, so no shrink check either


def test_the_first_year_takes_every_earlier_date():
    assert carto.year_filter(PERMITS, "2007") == "permitissuedate < '2008-01-01'"
    assert carto.year_filter(PERMITS, "2024") == "permitissuedate >= '2024-01-01' AND permitissuedate < '2025-01-01'"
    assert carto.year_filter(PERMITS, NO_DATE) == "permitissuedate IS NULL"
    assert carto.select(PERMITS, carto.year_filter(PERMITS, NO_DATE)) == "SELECT * FROM permits WHERE permitissuedate IS NULL"


def test_counts_by_year_folds_early_years_and_keeps_the_newest_change(monkeypatch):
    rows = [{"y": "1999", "n": 2, "c": "2010-05-01"}, {"y": "2007", "n": 3, "c": "2020-01-01"},
            {"y": "2024", "n": 5, "c": "2026-12-20"}, {"y": None, "n": 1, "c": None}]
    sql = []
    monkeypatch.setattr(carto, "get", lambda config, q, **_: sql.append(q) or {"rows": rows})
    assert carto.counts_by_year({}, PERMITS) == {
        "2007": {"source_count": 5, "source_changed": "2020-01-01"},
        "2024": {"source_count": 5, "source_changed": "2026-12-20"},
        NO_DATE: {"source_count": 1, "source_changed": ""}}
    assert sql == [("SELECT left(permitissuedate::text, 4) AS y, count(*) AS n, max(mostrecentinsp)::text AS c "
                    "FROM permits GROUP BY 1")]


def test_a_year_edited_in_place_is_due_when_its_newest_change_moves(monkeypatch, tmp_path):
    """With `changed`, a year whose count is the same but whose newest edit moved is reloaded."""
    path_counts = {"2024": {"source_count": 5, "source_changed": "2026-12-20"}}
    monkeypatch.setattr(carto, "counts_by_year", lambda config, t: path_counts)
    path = tmp_path / "carto_tables.yaml"
    path.write_text("sql_api: https://phl.carto.com/api/v2/sql\ntables:\n"
                    "  - {table: permits, name: li_permits, by_year: permitissuedate, first_year: 2007, changed: mostrecentinsp}\n")
    defs = carto.tables("phila", path)
    [schedule] = defs.schedules
    key = dg.AssetKey(["phila", "li_permits"])
    with dg.instance_for_test() as instance:
        instance.report_runless_asset_event(dg.AssetMaterialization(
            asset_key=key, partition="2024", metadata={"source_count": 5, "source_changed": "2026-12-20"}))
        ctx = dg.build_schedule_context(instance=instance, scheduled_execution_time=NOW)
        assert list(schedule(ctx) or []) == []
        path_counts["2024"]["source_changed"] = "2026-12-24"
        assert [r.partition_key for r in schedule(ctx)] == ["2024"]

