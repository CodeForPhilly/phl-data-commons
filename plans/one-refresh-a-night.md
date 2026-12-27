---
status: in-progress
depends: [refresh-memory]
specs:
  - specs/behaviors/nightly-runs.md
issues: []
---

# Plan: Launch one refresh a night

## Scope

On the first night with the refresh's extra ticks (4:00, then every quarter hour to 5:45), each of
the 8 ticks launched a full refresh run, some at the same time. All succeeded; one was wanted. The
schedule asked for the same run key on every tick, on the belief that Dagster launches one run per
run key. It does not for schedules: it dedupes a run key only within one scheduled execution time (a
retried tick), not across ticks.

In scope: `nightly_refresh` skipping when the night's refresh already exists, in any status; the
comments, docstrings and spec lines that credited the run key; a test that would have caught it.

Out of scope: `cloud_scheduler.py` (a skipped tick already reaches its queued-run wake check); the
year schedules' behaviour (only the comment that credited their run key).

## Implements

- `specs/behaviors/nightly-runs.md`: *One refresh a night*; the corrected *A year is asked for once
  while its run waits* and *The schedules wake the instance while their runs wait*.

## Approach

- `defs/schedules.py`: the request carries the tag `pdc/refresh_day: <night, Eastern>` and keeps its
  run key. Before asking, the schedule looks up runs of job `refresh` with that tag, in any status,
  and returns a `SkipReason` naming the run it found. A failed refresh is not relaunched by the later
  ticks. A refresh launched by hand has no tag, so it does not count.
- `lib/carto.py`: the `YEARS_CRONS` comment says what keeps the later ticks from asking again (a run
  in flight, a load that matches the source), not the run key.
- `tests/test_schedule.py`: against a real instance, the first tick asks; with a tagged refresh run
  QUEUED (NOT_STARTED as its stand-in), STARTED, SUCCESS or FAILURE, every later tick of the night
  skips with no request; the next night asks again; an untagged refresh does not suppress the tick.

## Validation

- [ ] The test above fails on the code before the fix and passes after
- [ ] `uv run ruff check`, `dbt parse`, `uv run pytest`, `uv run dg check defs` pass, locally and
      in CI

## Notes

`cloud_scheduler.py` `tick()` wakes the instance when `result.fired` (true for any tick of a running
schedule, skipped or not) and either the tick submitted a run or one of the schedule's runs is still
QUEUED (`_queued_run_ids`, by the `dagster/schedule_name` and `dagster/code_location` tags that the
first tick's run carries). So the skipped later ticks still wake the instance for the queued refresh.
Its module docstring's "a tick that skipped ... wakes nothing" means a skipped tick with no queued
run.

## Follow-ups

- A year whose load run fails is asked for again at the year schedule's next tick that night (up to
  six times). Decide whether that retry is wanted or should follow the refresh's one-launch rule.
