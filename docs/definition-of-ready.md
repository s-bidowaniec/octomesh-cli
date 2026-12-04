# Definition of Ready

An issue moves to `status:ready` only when all six conditions hold. Record the evidence in the issue.

| Key | Condition | Evidence |
| --- | --- | --- |
| D | Dependencies resolved | Linked issues/PRs that must land first are merged, or the item is scoped to work without them. |
| C | Contracts defined | Affected commands, tools, schemas, error codes named; ADR accepted if a shared interface changes. |
| A | Acceptance measurable | Each criterion has an observable result or refusal (code + exit) and, where relevant, a limit with units. |
| T | Test strategy known | Test file or selector to write first, public entry point, independent expected values, command to run. |
| F | Fixtures identified | Synthetic fixture or generator named. External evidence: anonymous id, owner, access path. |
| O | Owner assigned | Person or agent session that claims it, recorded in the issue and in [claims.md](claims.md). |

States: **needs-work** (some condition missing — list which), **ready** (all six), **blocked** (waiting for a named condition and its owner).
Re-check all six when scope, contract or owner changes.
