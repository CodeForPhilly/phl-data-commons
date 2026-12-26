---
status: accepted
date: 2026-12-16
supersedes: []
superseded_by:
governs: []
---

# 0004: The dbt step copies raw rows to the run's own disk before DuckDB reads them

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from the
README (the Deployment section, first written 2026-12-16) and the merged pull requests. It holds
only the reasoning those sources state; where they state none, it says "reason not recorded".

## Question

How does dbt-duckdb, in a deployed run, read the raw rows and snapshots that live in Cloud
Storage?

## Constraints

- Runs land raw rows in the bucket under `raw/<publisher>/<table>/`, and the dbt step rebuilds
  every table from them, every year of each table loaded by year included.
- DuckDB cannot read Cloud Storage with Google credentials, only with HMAC keys.
- The project does not create HMAC keys.

## Options

### A: Copy the raw rows and snapshots the dbt step needs to the run's disk first

- **Buys:** DuckDB reads local files; no HMAC keys are needed.
- **Costs:** every dbt step copies its inputs before it can start.

### B: Create HMAC keys and let DuckDB read the bucket directly

- **Buys:** no copy step.
- **Costs:** HMAC keys to create and hold, which the project does not do.

## Choice

A, because DuckDB cannot read Cloud Storage with Google credentials and the project creates no
HMAC keys. Why the project does not create HMAC keys: reason not recorded.

- B lost because it needs HMAC keys, which the project does not create.

Consequences accepted: the copy runs on every dbt step, before dbt can start.

## Revisit if

- DuckDB gains a way to read Cloud Storage with Google credentials.
- The project decides to create HMAC keys.
- The copy becomes too slow or too large for a run's disk.
