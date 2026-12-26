# Agent instructions

Read the [README](README.md) first: until the specs are extracted from it, it is the reference
for how the pipeline works, how to run it, and how to add a source.

## Spec-driven development (specops)

This project uses spec-driven development. `specs/` is the source of truth for what
*should be true*; `plans/` is the work-in-flight DAG that bridges specs to merged code.
The **specops** skill (`.agents/skills/specops/`) carries the full methodology — invoke it
(the skill triggers on "spec", "plan", starting a feature, etc.) before writing specs,
planning, or building.

- **Specs lead.** Before changing behavior, change the spec; bring code into conformance
  after. Spec↔code drift is a bug, not debt. Specs merge implemented-or-planned; a spec
  still being designed rides a draft planning PR, not the main branch. Until an area has a
  spec, the README is its reference (see `plans/extract-specs-from-readme.md`).
- **Never a spec-only PR.** Open the branch and PR for the *feature*, start it with the
  `docs(specs):` commits and the plan (draft PR is fine), add the implementation on the same
  branch, and merge only when the plan is complete.
- **Write down the options you weigh.** When planning weighs real alternatives, draft a
  decision record in `specs/decisions/` during that conversation, before the spec change,
  and have the human review it. It holds the reasoning and the rejected options; the spec
  holds the rule. Read a rule's linked record before proposing to change the rule. No
  real alternative, no record.
- **`plans/` is the planning system — not your built-in plan mode.** Every chunk of work
  lands as a file in `plans/` that freezes to `done` as the durable record of what got
  built. One feature branch carries decision record → spec → plan → code → closeout and
  merges with the plan complete; the issue tracker, not `plans/`, is the backlog. Don't let
  an ephemeral plan substitute for a plan file, and don't skip it for "small" changes.
  (Classic trap: an ad-hoc plan of "write spec X, then build it" that ends with neither a
  reviewed spec nor a plan file — split those into the two real artifacts.)
- **When to author a plan depends on intent:** mapping out a batch of specs → finish the
  batch first, then propose a *set* of plans; speccing one bounded feature in a mature
  project → draft the spec change and its plan in tandem; intent unclear → ask. The skill
  details each mode.
- **A spec change ripples to its plans.** After editing a spec, review the plans that
  implement it (`grep -l '<spec-path>' plans/*.md`) and offer to update them.

Query the DAG: `.agents/skills/specops/scripts/specops next` (what to work on next) and
`.agents/skills/specops/scripts/specops dag` (graph). List and check the decision records
with `.agents/skills/specops/scripts/specops decisions`.
