# Changelog

All notable changes are recorded here ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/), [SemVer](https://semver.org/)).

## [Unreleased]

### Added

- Repository conformance now uses repo-standard/1, pinned to agent-repo-template v1.0.0rc17. The Stage A1 quality gate retains the existing adapter and Rust suites.

### Changed

- Adopt repo-standard v1.0.0rc18 and declare Rust 1.96 as the Cargo MSRV.

### Fixed

- Update bundled SQLite to address RUSTSEC-2026-0459 and replace the yanked
  `pin-project-lite` version in the lockfile.
