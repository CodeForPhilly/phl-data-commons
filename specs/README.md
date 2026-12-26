# Specs

This project uses spec-driven development through the
[specops](../.agents/skills/specops/SKILL.md) skill. `specs/` is the source of truth for what
*should be true* of the pipeline and what it publishes. Code is brought into line with the specs,
and a difference between them is a bug.

## Where the design lives today

The project adopted specops on 2026-12-25, after it was built. Its design is still written in the
[README](../README.md) and in the merged pull requests. The specs are to be extracted from the
README by the plan [`extract-specs-from-readme`](../plans/extract-specs-from-readme.md). Until a
spec exists for an area, the README is the reference for it.

## Layout

```
specs/
├── README.md          this file
├── behaviors/
│   └── nightly-runs.md   the nightly runs' memory bound and their run queue
└── decisions/         decision records, when there are any: NNNN-<slug>.md
```

The extraction plan adds the other spec files (architecture, the published layout, loading,
deployment). `behaviors/nightly-runs.md` came first, with the fix for the refresh that ran out of
memory (`plans/refresh-memory.md`).

## Decision records

A decision record holds the reasoning behind one choice: the options weighed, the one chosen, and
why the others lost. It never states what the system does now; that is the spec's job. Once
accepted, a record is frozen. A changed mind is a new record that supersedes the old one. The
format and rules are in the skill's
[decisions protocol](../.agents/skills/specops/references/decisions-protocol.md).

A record is for substantial discussion or exploration that would land nowhere else. A choice
with one rejected option and a short reason gets a line beside its rule instead: "Not X,
because Y." There are no records yet; the README carries those lines until the specs exist.

List and check the records:

```bash
.agents/skills/specops/scripts/specops decisions
```
