# ADR 0001. Adopt repo-standard/1

- Status: Proposed
- Date: 2026-12-04
- Decision owner: repository maintainer

## Context

Octomesh provides a Rust CLI and MCP server with Python peer adapters. Agents and the
live bridge depend on the existing commands, tool names, and output formats.

## Decision

Adopt the rc17 mixed profile with the MCP capability and the public registry's
`mesh_` and `OCTOMESH_` namespaces. Use the standard's locked quality and conformance
checks. The [platform contract](../PLATFORM_CONTRACT.md) is the reference for
future interface work. Changes to existing runtime formats require a separate
decision and a migration for their callers.

Stage A1 retains the repository-owned quality workflow under the expiring CI
exception. [Stage A2](../../planning/acceptance-criteria.md) tracks the work required
to enable the managed quality workflow.

## Verification

Run `just check` to validate the standard configuration, Rust workspace, Python
adapters, and both build outputs.
