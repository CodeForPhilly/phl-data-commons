import importlib.util
from datetime import UTC
from pathlib import Path

import pytest

from phl_data_commons.lib import config
from phl_data_commons.lib.sources import Field

ROOT = Path(__file__).resolve().parents[1]


def load_script():
    spec = importlib.util.spec_from_file_location("new_collection", ROOT / "scripts" / "new_collection.py")
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def test_all_ported_rows_parse_and_some_are_enabled():
    every = config.load_datasets(enabled_only=False)
    assert len(every) == 68  # the 62 ported rows and six boundary sets
    assert len({d.id for d in every}) == 68
    enabled = config.load_datasets()
    assert {d.source for d in enabled} == {"arcgis", "carto"}
    assert any(d.yearly for d in enabled) and any(d.kind == "table" for d in enabled)


def test_a_row_must_say_where_its_data_is(tmp_path):
    bad = tmp_path / "datasets.yaml"
    bad.write_text("datasets:\n  - {id: x, title: X, topic: t, source: arcgis, kind: layer,"
                   " update_frequency: daily, frequency_source: u, min_days: 1, enabled: true}\n")
    with pytest.raises(ValueError, match="needs url"):
        config.load_datasets(bad)


def test_yearly_partitions_end_with_the_no_date_partition():
    d = config.Dataset(id="x", title="X", topic="t", source="carto", kind="layer", update_frequency="daily",
                       frequency_source="u", min_days=1, table="x", mode="yearly", date_col="d", first_year=2024)
    from datetime import datetime
    assert d.years(datetime(2026, 6, 1, tzinfo=UTC)) == ["2024", "2025", "2026", config.NULL_YEAR]
    assert d.freshness.days == 3


def test_generator_keeps_source_names_and_flags_undocumented_columns():
    gen = load_script()
    d = config.Dataset(id="x", title="X", topic="t", source="carto", kind="layer", update_frequency="daily",
                       frequency_source="u", min_days=1, table="x", mode="yearly", date_col="date_")
    fields = [Field("datex", "date_", "string"), Field("year", "year", "string"),
              Field("ward", "ward", "number", alias="Political ward")]
    model = gen.model_yaml(d, fields)["models"][0]
    cols = {c["name"]: c for c in model["columns"]}
    assert cols["date_"]["meta"]["expr"] == '"datex"'
    assert cols["source_year"]["meta"]["expr"] == '"year"'
    assert cols["ward"]["description"].startswith("Political ward")
    assert cols["date_"]["description"].startswith(gen.STUB)
    assert cols["year"]["meta"]["expr"] == 'left(cast("datex" as varchar), 4)'
    assert "geometry" in cols and model["config"]["options"]["partition_by"] == "year"


def test_a_dataset_loaded_by_year_keeps_no_snapshots():
    by_id = {d.id: d for d in config.load_datasets()}
    assert by_id["shooting_victims"].yearly and not by_id["shooting_victims"].snapshots
    assert all(d.snapshots for d in by_id.values() if not d.yearly)
