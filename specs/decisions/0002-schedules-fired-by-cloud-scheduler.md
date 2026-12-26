---
status: accepted
date: 2026-12-16
supersedes: []
superseded_by:
governs: []
---

# 0002: Fire schedules from Cloud Scheduler through a tick Job

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from the
README (the Deployment section, first written 2026-12-16) and the merged pull requests. It holds
only the reasoning those sources state; where they state none, it says "reason not recorded".

## Question

What starts a scheduled Dagster run in the deployment?

## Constraints

- The Cloud Run service (webserver, daemon sidecar, code server) has no minimum instance. It
  starts when someone opens the UI and scales to zero about 15 minutes after the last request
  (see [0003](0003-one-service-scaled-to-zero.md)).
- The deployment module ships a tick Job and a schedule kit (`cloud_scheduler.py`) that exports
  the code's schedules to `tf/schedules.auto.tfvars.json` for OpenTofu.

## Options

### A: Cloud Scheduler fires the module's tick Job

- **Buys:** schedules fire on time without any part of Dagster left running.
- **Costs:** the schedules live in two places, the code and `tf/schedules.auto.tfvars.json`.
  After a schedule change the file must be re-exported (the `check-dagster.yml` CI check fails
  until it matches) and someone must run `tofu apply`. Both the scheduler jobs and the tick Job
  ship stopped.

### B: An always-on Dagster daemon

- **Buys:** Dagster's usual way of firing schedules; the code is the only place they are
  defined, with no export and no apply step.
- **Costs:** an instance kept running. The sources record nothing further.

## Choice

A. Reason not recorded: the README states that schedules are fired by Cloud Scheduler through the
module's tick Job, but not why that was chosen over a daemon.

- B: why it lost is not recorded.

Consequences accepted: every schedule change needs a re-export and a `tofu apply` by a person
after the merge (PR 10 added five schedules that needed one), and a schedule can be RUNNING in
the code while its Cloud Scheduler job is stopped.

## Revisit if

- The service gets a minimum instance for another reason, so a daemon would be running anyway.
- The export-and-apply step causes missed or stale schedules in practice.
