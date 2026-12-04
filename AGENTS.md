# AGENTS.md

Entry point for coding agents and humans. Keep this file under 120 lines; put detail in `docs/` and link it.
Standard: **repo-standard/1.0.0rc18**, runtime contract **platform-contract/1** ([docs/PLATFORM_CONTRACT.md](docs/PLATFORM_CONTRACT.md)). Applicability profile and active exceptions: [.repo-standard.toml](.repo-standard.toml), [.standard/exceptions.toml](.standard/exceptions.toml).

## Purpose

`octomesh-cli`: Peer-to-peer agent delegation, messaging, and failover.

## Read first

1. [docs/index.md](docs/index.md): map of the docs and where each kind of task starts.
2. [docs/coding-style.md](docs/coding-style.md): rules for code you write here.
3. [docs/PLATFORM_CONTRACT.md](docs/PLATFORM_CONTRACT.md): CLI envelope, error codes, MCP, logs, config.
4. Active decisions: [docs/adr/README.md](docs/adr/README.md).

## Commands

| Task | Command |
| --- | --- |
| Set up | `just setup` |
| Hooks (once per checkout) | `just hooks` |
| Stage A1 quality gate | `just check` |
| Tests only | `just test` |
| Format | `just fmt` |
| Cross-language contract | `just contract` |
| Docs, data and conformance | `just docs`, `just data`, `just conformance` |

If `just` is not installed, use `uvx --from rust-just just <recipe>`.

## Rules

1. **Claim before you change.** Work only on an issue that is `status:ready`. Record your claim in the issue ([docs/claims.md](docs/claims.md) explains how), and work in your own branch or worktree (`git worktree add ../<repo>-<issue> -b <type>/<issue>-<slug>`). Never edit another session's worktree.
2. **Test first.** Write the failing test on the public interface, then the code ([docs/tdd.md](docs/tdd.md)).
3. **Small, single-purpose changes.** One issue per PR. No drive-by refactors.
4. **Contracts are sacred.** Changing a CLI command, MCP tool, schema, error code, config key or environment variable means updating the schema and tests, plus an ADR and CHANGELOG entry if the change is breaking.
5. **Keep existing CLI and MCP wire formats stable.** Send operational logs to stderr.
6. **English only** in code, docs, commits, issues and messages ([docs/coding-style.md](docs/coding-style.md#language)).
7. **Ask instead of guessing** when requirements conflict. Write the question in the issue and stop on that item.
8. **Never** push to `main`, rewrite shared history, disable a check to make CI pass, or commit secrets.

## Data

- Real data (client projects, measurements, production outputs) never goes into git, issues, PRs or logs.
- Keep live mesh configuration, databases, and workspaces outside version control.
- Tests use small synthetic fixtures created in a temporary directory. `tools/check_no_data.py` enforces this.
- Files in external formats are read and written with their required encoding, named explicitly ([coding-style](docs/coding-style.md#files-and-encodings)).

## Layout

| Path | What |
| --- | --- |
| `adapters/octomesh_adapters/` | Python package |
| `crates/octo-cli/, crates/octo-core/` | Rust crate |
| `schemas/` | JSON Schemas owned by this repo and the error-code catalog |
| `tests/contract/` | Cross-language and cross-repo contract tests |
| `docs/` | Contract, style guide, ADRs, onboarding |

## Before you open a PR

- `just check` passes locally. Paste the summary into the PR.
- Fill in the PR template: what and why, contract impact, verification (RED, then GREEN).
- Update `CHANGELOG.md` under "Unreleased" for user-visible changes.

## Handoff

When you stop, even mid-task, leave the next session able to continue without you:

- Push your branch, or record the worktree path.
- Write a handoff note in the issue with: state (done, remaining), the exact commands run and their results, open questions, and the next step.
- Update or release your claim in [docs/claims.md](docs/claims.md).
