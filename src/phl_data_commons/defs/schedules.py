from zoneinfo import ZoneInfo

import dagster as dg

from phl_data_commons.lib.carto import BY_YEAR

# Everything except the tables loaded by year, whose years load on their own schedules
# (nightly_<name>_years, lib/carto.py): every other source, dbt, publishing, the catalog and the
# docs page. Publishing writes nothing for a file whose rows did not change.
refresh = dg.define_asset_job(
    "refresh",
    selection=dg.AssetSelection.all() - dg.AssetSelection.tag(*next(iter(BY_YEAR.items()))),
    description="Load every source (but the tables loaded by year), build dbt, publish.",
    # Ahead of every year load in the run queue (they have the default priority, 0), so a backlog of
    # year loads never holds back the night's publishing.
    tags={"dagster/priority": "10"},
    # The steps that hold a table's files in the run's memory (the dbt steps, the shrink checks and
    # each publish, tagged pdc/memory) run one at a time, so the run needs memory for one table, not
    # several. The loads before them run two at a time. Each step is forked from a server that has
    # loaded the definitions once, not started afresh: with about 90 steps one at a time, loading
    # them again took 13 seconds a step.
    config={"execution": {"config": {"multiprocess": {
        "max_concurrent": 2, "tag_concurrency_limits": [{"key": "pdc/memory", "value": "table", "limit": 1}],
        "start_method": {"forkserver": {"preload_modules": ["phl_data_commons.definitions"]}}}}}},
)

# 4:00, after the nightly years schedules so it builds on new years, then a tick every quarter hour
# to 5:45. The 4:00 tick launches the night's refresh; the later ticks find it and skip
# (nightly_refresh). They are there to wake the instance while that run still waits in the queue:
# runs start only while the instance and its daemon are up, and cloud_scheduler.py wakes it when one
# of the schedule's runs is queued, even on a tick that skipped.
REFRESH_CRONS = ["0 4 * * *", "15,30,45 4 * * *", "*/15 5 * * *"]

# The night a scheduled refresh belongs to (its date, Eastern). A refresh launched by hand has none.
REFRESH_DAY = "pdc/refresh_day"


@dg.schedule(name="nightly_refresh", job=refresh, cron_schedule=REFRESH_CRONS, execution_timezone="America/New_York",
             default_status=dg.DefaultScheduleStatus.RUNNING)
def nightly_refresh(context: dg.ScheduleEvaluationContext):
    """One refresh a night: the night's first tick launches it, tagged with the night; every later
    tick finds a refresh run with that tag, in any status, and skips.

    Not the run key alone: Dagster dedupes a schedule's run key only within one tick (a retried tick),
    not across ticks, so each tick asking for the same key launched a refresh of its own. A failed
    refresh is not launched again by the later ticks (one launch a night; re-run it by hand), since
    retrying an hour-long run that keeps failing would fill the night. A refresh launched by hand has
    no tag, so it does not stop the night's."""
    day = context.scheduled_execution_time.astimezone(ZoneInfo("America/New_York")).date().isoformat()
    runs = context.instance.get_runs(filters=dg.RunsFilter(job_name=refresh.name, tags={REFRESH_DAY: day}), limit=1)
    if runs:
        return dg.SkipReason(f"the refresh for {day} was already launched: run {runs[0].run_id} ({runs[0].status.value})")
    return dg.RunRequest(run_key=f"refresh-{day}", tags={REFRESH_DAY: day})
