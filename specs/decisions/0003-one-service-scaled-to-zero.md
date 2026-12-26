---
status: accepted
date: 2026-12-16
supersedes: []
superseded_by:
governs: []
---

# 0003: One Cloud Run service that scales to zero, each run its own Job execution

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from the
README (the Deployment section, first written 2026-12-16) and the merged pull requests. It holds
only the reasoning those sources state; where they state none, it says "reason not recorded".

## Question

How is Dagster laid out on Cloud Run, and where does a run execute?

## Constraints

- The deployment uses the public `terraform-google-dagster-cloud-run` module (v0.6.1) and, the
  README says, follows its complete example and an earlier deployment of the same pattern.
- The sources name no alternative layout in full. The README's words "with no minimum instance"
  imply the one alternative below.

## Options

### A: One service with no minimum instance; each run as its own Cloud Run Job execution

- **Buys:** the webserver, daemon sidecar and code server share one service that runs only while
  someone uses the UI; each run gets its own execution (2 vCPU, 4 GiB).
- **Costs:** the first visit after a quiet spell starts the instance and takes a minute or two.

### B: The same service with a minimum instance kept running

- **Buys:** the UI answers at once.
- **Costs:** an instance running at all hours. The sources record nothing further.

## Choice

A. Reason not recorded: the README states the layout and its cold start, and that it follows the
module's complete example and an earlier deployment of the same pattern, but not why scaling to
zero was preferred.

- B: why it lost is not recorded.

Consequences accepted: a slow first page load after a quiet spell, and nothing in Dagster runs
between visits, which is why schedules need another trigger
([0002](0002-schedules-fired-by-cloud-scheduler.md)).

## Revisit if

- The cold start gets in the way of people using the UI.
- A run no longer fits in one Job execution.
