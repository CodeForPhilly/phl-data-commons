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
└── decisions/         decision records: the options weighed for one choice, and why one won
    └── NNNN-<slug>.md
```

The extraction plan adds the spec files themselves (architecture, the published layout,
loading, deployment) next to `decisions/`.

## Decision records

A decision record holds the reasoning behind one choice: the options weighed, the one chosen, and
why the others lost. It never states what the system does now; that is the spec's job. Once
accepted, a record is frozen. A changed mind is a new record that supersedes the old one. The
format and rules are in the skill's
[decisions protocol](../.agents/skills/specops/references/decisions-protocol.md).

Records 0001 to 0008 were written after the fact from the README and the pull requests. They
contain only the reasoning those sources state, and say "reason not recorded" where they state
none.

List and check the records:

```bash
.agents/skills/specops/scripts/specops decisions
```
