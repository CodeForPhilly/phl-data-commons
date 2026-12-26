---
status: accepted
date: 2026-12-16
supersedes: []
superseded_by:
governs: []
---

# 0001: Keep Dagster's state in a private bucket, with no database

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from the
README (the Deployment section, first written 2026-12-16) and the merged pull requests. It holds
only the reasoning those sources state; where they state none, it says "reason not recorded".

## Question

Where do the deployed Dagster's runs, events and schedule state live?

## Constraints

- Dagster runs on Google Cloud Run through the public `terraform-google-dagster-cloud-run`
  module (v0.6.1). The README says the deployment follows the module's complete example and an
  earlier deployment of the same pattern.
- The storage that keeps this state in a bucket, `dagster-gcs-storage`, is experimental. The
  README says it is why Dagster is pinned to 1.13.33.

## Options

### A: A private state bucket (`dagster-gcs-storage`)

- **Buys:** no database to run. The sources do not say more than that.
- **Costs:** the storage is experimental, and Dagster is pinned to the one version it works
  with (1.13.33).

### B: A Postgres database (Cloud SQL)

- **Buys:** Dagster's usual, non-experimental storage, so the pin that option A forces would not
  apply.
- **Costs:** a database to run. The sources record nothing further.

## Choice

A. Reason not recorded: the sources state the choice ("No database") and its cost, and that the
deployment follows the module's complete example and an earlier deployment of the same pattern,
but not why a bucket was preferred to a database.

- B: why it lost is not recorded.

Consequences accepted: Dagster cannot be upgraded past 1.13.33 until the bucket storage supports
the newer version, and the deployment depends on experimental code for all of its run history.

## Revisit if

- The bucket storage blocks a Dagster upgrade the project needs, or stops being maintained.
- Run history in the bucket proves unreliable.
