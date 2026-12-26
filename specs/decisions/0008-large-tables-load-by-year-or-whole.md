---
status: accepted
date: 2026-12-25
supersedes: []
superseded_by:
governs: []
---

# 0008: Large logs load by year, large layers skip when unchanged, current-state tables load whole

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from PR 10
(merged 2026-12-25) and the README's "Add a source" section. It holds only the reasoning those
sources state; where they state none, it says "reason not recorded".

## Question

How are the large listings loaded, the ones a nightly full reload handles badly?

## Constraints

- Twelve of the last 46 listings were large and needed loader changes. The largest take hours in
  full; 311 requests are six million rows. Requests go out 1,000 rows per page.
- ArcGIS layers report `editingInfo.lastEditDate`, the last time the layer was edited. Some
  layers report none.
- Some large Carto tables are logs: rows are added as events happen, each with a date that does
  not change. Others, such as OPA properties and business licenses, hold the current state of
  each record, which changes in place.

## Options

### A: Load every table whole, every night

- **Buys:** one way to load everything; no partitions.
- **Costs:** the largest tables take hours on every run.

### B: Load every large table by year

- **Buys:** a nightly run reloads only the years that moved.
- **Costs:** for a table whose records change in place, no date keeps a row in one year, so
  splitting by year would miss edits.

### C: By year for logs, whole for current-state tables, and an unchanged-layer skip for ArcGIS

- **Buys:** a log reloads only the years never loaded or whose row count or newest change moved,
  plus the two newest years weekly. Any ArcGIS layer whose `lastEditDate` matches the last load
  is recorded again without fetching a row. Tables whose records change in place stay correct.
- **Costs:** each table loaded by year gets its own partitions, job, nightly schedule and shrink
  check. A layer that reports no date is refetched every time.

## Choice

C. OPA properties and business licenses load whole because they hold each record's current
state, which changes in place, so splitting by year would miss edits. Why logs load by year
rather than whole: the sources record that the large listings needed the change and how long the
largest take in full, but give no further reason.

- A lost on the time the largest tables take in full (reason not recorded beyond that).
- B lost because splitting a current-state table by year would miss edits.

Consequences accepted, as PR 10 lists them: parcels, building footprints and lead certifications
are edited daily, so the skip rarely helps them, which is about 1,700 requests a night (a weekly
cap is an option, not taken); real estate transfers start their yearly partitions at 2000, with
earlier records folded into that first partition; the five new nightly schedules need a
`tofu apply` after merge ([0002](0002-schedules-fired-by-cloud-scheduler.md)).

## Revisit if

- A table loaded by year turns out to change rows in place.
- The nightly requests to the daily-edited layers become a burden on the publisher.
