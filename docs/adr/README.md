# Architecture decision records

Decisions that others depend on (interfaces, formats, dependencies, deviations from the platform contract) are recorded here.

| ADR | Decision | Status |
| --- | --- | --- |
| [0001](0001-adopt-platform-contract.md) | Adopt repo-standard/1 | Proposed |
| [0002](0002-agent-self-delegation-routing.md) | Agent-mode self-delegation and lossless caller chains | Proposed |

## Process

1. Copy [0000-template.md](0000-template.md) to the next number, status `Proposed`, and open a PR.
2. The contract owner and a representative of each affected consumer review it.
3. On merge set `Accepted` and update this index. To change a decision, write a new ADR that supersedes the old one; mark the old one `Superseded by NNNN`.
