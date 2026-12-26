---
status: accepted
date: 2026-12-17
supersedes: []
superseded_by:
governs: []
---

# 0006: Logs loaded by year keep no snapshots, and a published year never shrinks

Decided by the maintainers. This record was written after the fact, on 2026-12-25, from PR 2
(merged 2026-12-17) and the README's "Current and historical queries" section. It holds only the
reasoning those sources state; where they state none, it says "reason not recorded".

## Question

How is history kept for a table published as one file per year, and what stops a bad load from
wiping out a published year?

## Constraints

- Every other published table keeps a dated snapshot of each extract that changed.
- A table loaded by year is a log: rows are added as events happen, and each has a date that
  does not change. Closed past years grow when the publisher adds a late record, or stay the
  same; the current year grows.
- A faulty response from the source (no rows, or far fewer) would otherwise replace a good year.

## Options

### A: Dated snapshots for these tables too, and replace a year with whatever loaded

- **Buys:** one history scheme for every table.
- **Costs:** snapshot copies of a log that already holds its own history, and nothing to stop a
  faulty response from replacing a published year.

### B: No snapshots; a year's file is only ever replaced by one with at least as many rows

- **Buys:** no duplicate history. A faulty response cannot wipe out a published year: a blocking
  asset check, `partitions_never_shrink`, stops the publish step in that run, and the publish
  step makes the same comparison itself before writing, so a run that leaves out the check
  cannot shrink a year either. Object versioning on the bucket keeps a replaced file for 90 days
  as a second line of defence.
- **Costs:** when a publisher really deletes rows, someone must pass a tolerance for one run or
  fix the source. A revision of a past year that leaves its row count unchanged replaces the file,
  and the earlier rows survive only as a noncurrent version for those 90 days.

## Choice

B. No snapshots, because a log partitioned by year is its own history. No shrinking, so that a
faulty response from the source cannot wipe out a published year. The allowed loss defaults to
0: no loss at all.

- A lost on both counts: the snapshots would duplicate history the log already holds, and it
  would let a bad load replace a good year.

Consequences accepted: genuine deletions at the source need a person to act; tracking in-place
revisions row by row is not built.

## Revisit if

- A publisher starts deleting or rewriting past rows of a log as a matter of course.
- Readers need to see past versions of a year beyond the 90 days that object versioning keeps.
