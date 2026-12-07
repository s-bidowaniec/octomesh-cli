# ADR 0002. Versioned CLI error object for `ask` and `job`

- Status: Proposed
- Date: 2026-12-06
- Decision owner: repository maintainer
- Evidence: PR #13; affected surface: `octo ask`, `octo job ...`, the MCP
  `mesh_ask` and `mesh_job_*` tools, `octo status`, config and store resolution

## Context

Before this change `octo ask` and `octo job ...` failed with exit 1, a text
message on stderr and an empty stdout. Scripts and agents could not tell an
unknown job from a broken config or an exhausted peer chain without parsing
English text. [ADR 0001](0001-adopt-platform-contract.md) requires a separate
decision and a migration for changes to existing runtime formats.

The shared [platform envelope](../../schemas/cli-envelope.v1.schema.json)
(`ok`/`data`/`error`/`meta`, `E_*` codes, exit 1 reserved for crashes) would
also change every success output: quick `ask` prints the peer answer as text,
and `job status` prints a bare status object that existing callers read with
`jq .state`.

## Alternatives

1. **Adopt the shared envelope now.** Uniform with other repositories, but it
   breaks every success output at once and needs `--format text` plus a
   deprecation period for quick `ask`. Too large for a bug-fix PR.
2. **Keep text errors.** No migration, but the problem stays.
3. **Add an Octomesh-owned, versioned error object for failures only.**
   Success output stays byte-compatible; failures become machine-readable.
   It deviates from the shared envelope, which this ADR records.

## Decision

Option 3. On failure, `octo ask` and `octo job ...` print exactly one JSON
line on stdout and the message on stderr:

```json
{"error":{"code":"unknown_job","config":"/path/to/octomesh.toml","db":"/path/to/.octomesh/state.db","message":"..."},"schema_version":"cli-error/1"}
```

The object is defined by [`schemas/cli-error.v1.schema.json`](../../schemas/cli-error.v1.schema.json)
(`urn:octomesh:schema:cli-error:1`) with golden vectors under
`schemas/examples/cli-error/v1/`. Codes and exit statuses:

| Code | Exit | Shared code it maps to for a future migration |
| --- | --- | --- |
| `invalid_config` | 1 | `E_CONFIG` (exit 2) |
| `internal` | 1 | `E_EXECUTION` (exit 5) |
| `invalid_request` | 2 | `E_PARAM` |
| `self_invocation`, `max_depth` | 2 | `E_POLICY` (exit 4) |
| `unknown_target` | 2 | `E_PARAM` |
| `invalid_job_id` | 3 | `E_PARAM` (exit 2) |
| `unknown_job` | 3 | `E_NO_DATA` |
| `peers_unavailable` | 4 | `E_DEPENDENCY` (exit 5, retryable) |
| `queue_timeout` | 4 | `E_TIMEOUT` (exit 5, retryable) |

`octo job wait` adds exit 5 (job ended `failed`, `cancelled` or
`interrupted`) and 124 (wait timed out); both print the job status, not the
error object. Usage errors of `ask` and `job`, including a missing `job`
subcommand, use `invalid_request`. Explicit `--help` and `--version` stay
plain text with exit 0. Paths in the object are UTF-8 text; bytes that are
not UTF-8 are replaced with U+FFFD.

Deviations from the shared contract, accepted until a `cli-error/2` or the
shared envelope replaces this object: lower-case codes without the `E_`
prefix; no `ok`, `data`, `meta`, `hint` or `retryable` fields; exit 1 for
config and internal errors; exit 3 for a malformed job id; exit 4 for
retryable capacity errors; success output is not wrapped.

MCP tools keep `isError: true` with a text result and now prefix the message
with the same code, for example `mesh_job_status failed: [unknown_job] ...`.

The same PR also changes config discovery (nearest enclosing `octomesh.toml`
before the global config) and therefore the default store for commands run
in a workspace subdirectory. A former default store that still holds data
keeps being used, with a stderr warning, until the caller selects a store
explicitly or moves the former one away, so an upgrade never silently
switches an existing caller to an empty blackboard. The check is made once
per former store; choosing the workspace store is recorded in
`<workspace>/.octomesh/implicit-store-choices` under that store's canonical
path, so a later write to the former store does not switch the caller back,
and another profile whose former store differs is still checked. A caller that selects a store
explicitly (`--db` or `$OCTOMESH_DB`) but not the config keeps the global
config an older binary paired with it, whatever the store's path, so its
routing never changes silently either.

## Consequences

Breaking cases for existing callers and their migration:

- **Exit status.** `ask` and `job` failures exit 2, 3 or 4 instead of 1.
  Callers that test for non-zero keep working. Callers that test `== 1`
  must test for non-zero, or switch on `error.code`.
- **stdout on failure.** It now holds the error object. A quick-mode script
  that used stdout as the answer must check the exit status first.
- **Former exit 0.** `octo ask --readonly --mode agent` and MCP `mesh_ask`
  with `readonly: true` and `mode: "agent"` silently ran a quick request and
  exited 0. They are now rejected with `invalid_request`. Drop one of the two
  options. An inherited `OCTOMESH_READONLY=1` still runs quick, with a
  warning.
- **Store in subdirectories.** Without `./octomesh.toml`, `$OCTOMESH_CONFIG`
  or `$OCTOMESH_DB`, a command in a workspace subdirectory now uses the
  workspace config and `<workspace>/.octomesh/state.db` instead of the
  global or `./.octomesh` store. Before upgrading, let running jobs finish or
  poll them with the `--db` that the `unknown_job` hint prints.
- **MCP error text.** Clients that match error text must allow the `[code]`
  prefix; clients should decide on the code only.
- **MCP config edits.** A running `mcp-serve` keeps serving the configuration
  it loaded, for quick requests and detached jobs. `mesh_status` reports
  `config_reload_pending` and marks blackboard peers with `configured`.
  Restart the server to apply an edit.

Consumers detect the version with `schema_version`. A replacement object
will use a new major (`cli-error/2`) or the shared envelope, behind its own
ADR and a transition period in which the old format stays selectable.

## Verification

- `crates/octo-cli/src/main.rs` test
  `every_error_class_is_in_the_versioned_schema` pins every code and exit
  status of `classify_error` to the schema.
- `crates/octo-cli/tests/cli_contract_integration.rs` validates every CLI
  error it produces against the schema, checks the golden vectors, and
  covers usage errors, non-UTF-8 paths, MCP codes and the served config.
- `cargo test --workspace`
