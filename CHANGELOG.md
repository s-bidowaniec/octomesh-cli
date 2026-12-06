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
  "cannot invoke itself". New config key `allow_self_agent` (default `true`);
  set it to `false` for the previous behaviour. Quick mode still refuses
  self-calls, and the caller chain and `max_depth` still bound recursion. A
  peer already in the caller chain now fails with the distinct error
  "Anti-loop violation: peer '<name>' is already in the delegation chain".
- Update bundled SQLite to address RUSTSEC-2026-0459 and replace the yanked
  `pin-project-lite` version in the lockfile.
