# Documentation index

Start here to find where each kind of task begins. Agents: read [../AGENTS.md](../AGENTS.md) first.

## By task

| I want to… | Read | Then run |
| --- | --- | --- |
| Start on this repo | [onboarding.md](onboarding.md) | `just setup && just check` |
| Pick up an issue | [definition-of-ready.md](definition-of-ready.md), [claims.md](claims.md) | — |
| Add or change behavior | [tdd.md](tdd.md), [coding-style.md](coding-style.md) | `just test` |
| Add a CLI command or MCP tool | [PLATFORM_CONTRACT.md §2](PLATFORM_CONTRACT.md#2-cli-envelope-and-exit-codes), [§4](PLATFORM_CONTRACT.md#4-mcp-servers) | `just contract` |
| Change a schema or error code | [PLATFORM_CONTRACT.md §3](PLATFORM_CONTRACT.md#3-exchanged-data-and-json-schemas), [§9](PLATFORM_CONTRACT.md#9-versioning-and-compatibility) | `just check` |
| Decide between alternatives | [adr/README.md](adr/README.md) | — |
| File or triage issues | [github-governance.md](github-governance.md) | — |
| Look up a term | [glossary.md](glossary.md) | — |

## All documents

- [PLATFORM_CONTRACT.md](PLATFORM_CONTRACT.md): the shared contract between repositories.
- [coding-style.md](coding-style.md): code rules for humans and agents.
- [onboarding.md](onboarding.md): first hour in the repo.
- [tdd.md](tdd.md): RED → GREEN → refactor with synthetic fixtures.
- [definition-of-ready.md](definition-of-ready.md): when an issue may be started.
- [claims.md](claims.md): who works on what; worktrees; handoff.
- [github-governance.md](github-governance.md): labels, issues, PRs, merging.
- [glossary.md](glossary.md): domain terms.
- [NAMESPACES.md](NAMESPACES.md): registry of MCP and environment prefixes.
- [adr/README.md](adr/README.md): decision records.
- [Native agents](native-agents.md) explains detached agent jobs.
- [Shared workspace](shared-workspace.md) explains encrypted file exchange.
- [Internxt backup](internxt-backup.md) explains backup storage and verification.
