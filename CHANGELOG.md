# Changelog

All notable changes are recorded here ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/), [SemVer](https://semver.org/)).

## [Unreleased]

### Added

- Repository conformance now uses repo-standard/1, pinned to agent-repo-template v1.0.0rc17. The Stage A1 quality gate retains the existing adapter and Rust suites.

### Changed

- Adopt repo-standard v1.0.0rc18 and declare Rust 1.96 as the Cargo MSRV.

### Fixed

- Agent-mode jobs may target a peer with the caller's own name (for example
  `octo ask claude --mode agent` from a Claude session) instead of failing with
  "cannot invoke itself". New optional config key `allow_self_agent`. Unset,
  role targets keep skipping the caller as before; `true` lets a role fall
  back to the caller after every other eligible peer; `false` restores the
  previous refusal. Quick mode still refuses self-calls, and the caller chain
  and `max_depth` still bound recursion. A peer already in the caller chain
  now fails with the distinct error
  "Anti-loop violation: peer '<name>' is already in the delegation chain".
  An empty caller names `[peers.""]` when the config defines it, so these
  rules also apply to it, and quick mode refuses `octo ask "" --caller ""`.
  Quick-mode roles skip `[peers.""]` for `--caller ""`; a role whose only
  member is `""` now fails with all candidates unavailable instead of
  running the empty peer. A role named `""` with another eligible member
  still serves `--caller ""` in every mode.
  Agent-mode roles also skip `[peers.""]` for `--caller ""` when
  `allow_self_agent` is unset or `false`, and `true` moves it to the end of
  the role. This can change the selected peer: a role such as
  `["", "backup"]` ran the empty peer before and now runs `backup`.
  A role target is no longer refused because its name matches the caller or
  a peer in the caller chain, in any mode. Its members are checked
  individually, so an eligible member still serves it (for example a role
  `primary = ["backup"]` called from a child of `primary`). A direct peer in
  the chain is still refused at once and reports "already in the delegation
  chain" in every mode and policy, even when it is also the caller.
  See [ADR 0002](docs/adr/0002-agent-self-delegation-routing.md).
- Child processes also receive `OCTOMESH_CALLER_CHAIN_JSON`, a lossless form
  of the caller chain specified by `schemas/caller-chain.v1.schema.json`,
  with golden vectors under `schemas/examples/caller-chain/v1/`. Peer names
  containing commas or surrounding spaces, and the empty peer name, no
  longer lose their recursion guard in nested callbacks. A value that does
  not match the schema falls back to `OCTOMESH_CALLER_CHAIN`.
- Update bundled SQLite to address RUSTSEC-2026-0459 and replace the yanked
  `pin-project-lite` version in the lockfile.
