# Claims and worktrees

One line per active claim. Add yours in the first commit of your branch (or in the issue if you cannot push), and remove it when the issue closes.

## Rules

- One claim per session per issue. Two sessions on the same issue: the later one stops and asks in the issue.
- Each parallel task gets its own worktree: `git worktree add ../<repo>-<issue> -b <type>/<issue>-<slug> origin/main`.
- Never edit, reset or delete another session's worktree or branch.
- Statuses: `claimed`, `in-progress`, `blocked` (say on what), `in-review`.
- Handing off: update the row with the new owner, branch and commit, and leave a handoff note in the issue (state, commands run and results, next step).

## Active claims

| Issue | Owner (person / agent session) | Status | Branch / worktree | Since |
| --- | --- | --- | --- | --- |
| [Stage A2a](../planning/acceptance-criteria.md) | Codex | in-review | `chore/standard-adoption-a2` | 2026-12-04 |
