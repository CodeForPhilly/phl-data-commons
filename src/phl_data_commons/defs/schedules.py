import dagster as dg

# Everything except the shooting victims, whose years load on their own schedule
# (phila/shooting_victims.py): every other source, dbt, publishing, the catalog and the docs page.
# Publishing writes nothing for a file whose rows did not change.
refresh = dg.define_asset_job(
    "refresh",
    selection=dg.AssetSelection.all() - dg.AssetSelection.assets(["phila", "shooting_victims"]),
    description="Load every source (but the yearly shooting victims), build dbt, publish.",
)

nightly_refresh = dg.ScheduleDefinition(
    name="nightly_refresh",
    job=refresh,
    cron_schedule="0 4 * * *",  # after nightly_shooting_victims_years, so it builds on new years
    execution_timezone="America/New_York",
    default_status=dg.DefaultScheduleStatus.RUNNING,
)
