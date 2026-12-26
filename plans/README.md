# Plans

Specs say what should be true; plans say how the project gets there next. Each file here is one
bounded piece of work: its scope, the specs it implements, the plans it depends on, and the checks
that show it is done. A plan freezes when its pull request merges, as the record of what was
built.

The full protocol (frontmatter, statuses, the closeout commit) is in the skill's
[plans protocol](../.agents/skills/specops/references/plans-protocol.md). The issue tracker, not
this folder, is the backlog.

There is no status table or graph here, because it would go stale. Ask the CLI instead:

```bash
.agents/skills/specops/scripts/specops        # dashboard
.agents/skills/specops/scripts/specops next   # what is ready to work on
.agents/skills/specops/scripts/specops dag    # the dependency graph, as Mermaid
```
