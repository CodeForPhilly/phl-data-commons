import dagster as dg

from phl_data_commons.lib.carto import BY_YEAR

# Everything except the tables loaded by year, whose years load on their own schedules
# (nightly_<name>_years, lib/carto.py): every other source, dbt, publishing, the catalog and the
# docs page. Publishing writes nothing for a file whose rows did not change.
refresh = dg.define_asset_job(
    "refresh",
    selection=dg.AssetSelection.all() - dg.AssetSelection.tag(*next(iter(BY_YEAR.items()))),
    description="Load every source (but the tables loaded by year), build dbt, publish.",
)

nightly_refresh = dg.ScheduleDefinition(
    name="nightly_refresh",
    job=refresh,
    cron_schedule="0 4 * * *",  # after the nightly years schedules, so it builds on new years
    execution_timezone="America/New_York",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
