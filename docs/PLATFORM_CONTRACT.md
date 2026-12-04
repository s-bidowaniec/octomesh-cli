<!-- Managed by agent-repo-template 1.0.0rc17. Do not edit; request changes upstream. -->
# Platform contract v1

This contract lets tools in separate repositories, written in Python or Rust, work together and stay predictable for LLM agents.
A repository that adopts it declares `platform-contract/1` in its `AGENTS.md`. Any deviation is recorded in an ADR.

The key words MUST, SHOULD and MAY are used as in RFC 2119.
The reference implementation lives in the shared runtime repository (Python package and Rust crate with shared vectors); the template ships only the schemas.

## Contents

1. [Repository baseline](#1-repository-baseline)
2. [CLI envelope and exit codes](#2-cli-envelope-and-exit-codes)
3. [Exchanged data and JSON Schemas](#3-exchanged-data-and-json-schemas)
4. [MCP servers](#4-mcp-servers)
5. [Structured logging](#5-structured-logging)
6. [Configuration](#6-configuration)
7. [Paths, state and real data](#7-paths-state-and-real-data)
8. [The Python and Rust boundary](#8-the-python-and-rust-boundary)
9. [Versioning and compatibility](#9-versioning-and-compatibility)
10. [Task runner](#10-task-runner)
11. [Contract tests between repositories](#11-contract-tests-between-repositories)
12. [Adoption levels](#12-adoption-levels)

## 1. Repository baseline

Every repository MUST contain:

| File | Purpose |
| --- | --- |
| `AGENTS.md` (at most 120 lines) and `CLAUDE.md` (`@AGENTS.md`) | Agent entry point: goal, rules, commands, data policy, handoff. |
| `llms.txt` | Index of the docs, for LLMs. |
| `README.md`, `CONTRIBUTING.md`, `SECURITY.md`, `CHANGELOG.md`, license files | For humans. |
| `justfile` | The shared task names from [section 10](#10-task-runner). |
| `docs/index.md`, `docs/adr/` | Navigation and decisions. |
| `schemas/` | Versioned JSON Schemas and an optional repository-owned `error-codes.local.json`. |
| `.github/` | Issue forms, PR template, CI workflows, `labels.yml`. |
| `.gitignore`, `.gitattributes`, `.editorconfig` | Hygiene: LF, UTF-8, no data. |

A repository holds exactly one build root per language: one `pyproject.toml` (or a uv workspace) and one Cargo workspace.
Tools that are forked into another repository MUST become a dependency or be removed. Two diverging copies of the same tool are not allowed.

## 2. CLI envelope and exit codes

### 2.1 Output channels

- A **machine command** writes exactly one JSON object to stdout ([schema](../schemas/cli-envelope.v1.schema.json)). The object is UTF-8 without a BOM and ends with one LF. Nothing else goes to stdout.
- Logs, progress and tracebacks go to **stderr** ([section 5](#5-structured-logging)).
- `--help` and `--version` print plain text and exit `0`. They are the only text output on stdout.
- A usage error MUST NOT print help on stdout. It returns an `E_PARAM` envelope.
- A tool that also has human-readable output keeps the envelope as the default for machine commands. Human output is selected with `--format text`.
  During migration, an existing text CLI MAY keep text as the default and add `--json`. New commands MUST follow this section.
- If stdout cannot be written (closed pipe, full disk), the tool does not retry. It writes one line to stderr and exits with the code it had already decided.
- Native code loaded in-process MUST NOT write to stdout. If that cannot be guaranteed, run it in a worker process ([section 8](#8-the-python-and-rust-boundary)).

### 2.2 Shape

```json
{"data":{"digest":"ba78…"},"error":null,"meta":{"duration_ms":3,"truncated":false},"ok":true}
```

```json
{"data":null,"error":{"code":"E_NO_DATA","context":{"path":"in.txt"},"hint":"","message":"input file does not exist","retryable":false},"meta":{"duration_ms":0,"truncated":false},"ok":false}
```

| Field | Rule |
| --- | --- |
| `ok` | `true` if and only if `error` is `null`. |
| `data` | An object on success, `null` on error. Command-specific and documented by a schema. |
| `error.code` | A stable code `E_[A-Z0-9_]+` from the catalog. Clients decide on the code and the exit code, never on `message`. |
| `error.message` | Non-empty and human-readable. It may change between versions. |
| `error.hint` | The next step for the caller, or `""`. |
| `error.retryable` | `true` only if repeating the identical request may succeed (timeouts, unavailable dependency, a lock that was released). |
| `error.context` | Optional. Safe machine-readable diagnostics: `field`, `path`, `offset`, `limit`, `actual`, and the tail of an external tool's stderr (redacted, at most 4 KiB). |
| `meta.duration_ms` | Elapsed time in whole milliseconds, as a non-negative integer. It is excluded from any hash of the result. |
| `meta.truncated` | `true` if any list or diagnostic in `data` or `error` was cut. |

**Canonical serialization.** Keys are sorted. Separators are compact (`,` and `:`). Non-ASCII characters are written as-is, not escaped. NaN and infinity are not allowed.
In Python: `json.dumps(v, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False)`. In Rust: `serde_json::to_string`, with the `preserve_order` feature disabled.
Identical results therefore give identical bytes in both languages.

**Large results.**
- A list in `data` holds at most 200 items. Above that, set `meta.truncated = true` and return `data.next_cursor`.
- Bulky output is written to a file and referenced as `data.artifacts: [{"path", "kind", "sha256", "bytes"}]`. It is not inlined.

### 2.3 Exit codes

| Exit | Class | Shared codes |
| --- | --- | --- |
| `0` | Success | — |
| `1` | Reserved: crash before an envelope was written. Callers treat it as `E_EXECUTION`. | — |
| `2` | Invalid input, configuration or output target | `E_PARAM`, `E_SCHEMA`, `E_CONFIG`, `E_OUTPUT_EXISTS`, `E_PATH_TRAVERSAL` |
| `3` | Missing data, or a state that needs a fresh run | `E_NO_DATA`, `E_STALE`, `E_CONFLICT` |
| `4` | Refused by a quality gate or policy | `E_QA_FAIL`, `E_POLICY` |
| `5` | Execution failure, limit, or unavailable dependency | `E_EXECUTION`, `E_RESOURCE_LIMIT`, `E_TIMEOUT` (retryable), `E_DEPENDENCY` (retryable) |
| `130` | Interrupted (SIGINT) | no envelope guaranteed |

[`schemas/error-codes.v1.json`](../schemas/error-codes.v1.json) defines the managed codes.

**Domain codes.** Add repository-owned codes in `schemas/error-codes.local.json`. Use the
`error-codes/1` schema version and a `codes` object with the managed entry structure.
Each local code uses exit class 2, 3, 4, or 5 and must be unique across both catalogs.
Keep the meaning of each published code stable. Conformance validates the merged catalog.

```json
{
  "schema_version": "error-codes/1",
  "codes": {
    "E_CRS_MISMATCH": {"exit": 2, "retryable": false, "meaning": "Inputs use different coordinate reference systems."}
  }
}
```

**External tools.** A failure of an external program is classified from that program's exit code, never from substrings of its output. For example, a sync tool's "temporary error" becomes `E_DEPENDENCY` with `retryable=true`, and its "not found" becomes `E_NO_DATA`. Any code without a mapping is `E_DEPENDENCY` with `context.exit_code` and `context.stderr_tail`.

### 2.4 Boundary rules

- Only the outermost function (`main` and the MCP tool handler) converts errors to envelopes. Inner layers raise or return typed errors. See [coding-style.md](coding-style.md#errors).
- An unexpected exception becomes `E_EXECUTION`. The traceback goes to stderr as a log record with `event = "command.crash"`.
- Before doing expensive work, validate arguments, configuration and the output target, in that order.
- A refusal leaves earlier outputs untouched.

## 3. Exchanged data and JSON Schemas

- Every document that crosses a process, repository or time boundary has a JSON Schema (draft 2020-12). This covers CLI `data`, MCP tool input and output, manifests, queue entries and config files.
- **File naming.** Schemas live in `schemas/<name>.v<major>.schema.json` with `$id: "urn:<project>:schema:<name>:<major>"`.
- **Version field.** Persisted documents carry `"schema_version": "<name>/<major>"`. A reader refuses an unknown major with `E_SCHEMA`. It never guesses.
- **Strict inputs.** Input schemas use `additionalProperties: false`. Unknown fields are errors, so a typo in an agent's call fails loudly.
- **Tolerant outputs.** Consumers MUST ignore unknown fields in outputs. Adding an optional output field is a minor change. Removing, renaming or retyping a field, or tightening an input, is a major change.
- **Ownership.** Each schema has exactly one owning repository. Consumers pin a copy at a released version and check its hash in a contract test. They never edit the copy.
- **Golden vectors.** Valid and invalid examples live in `schemas/examples/<name>/v<major>/{valid,invalid}/*.json`. Both producer and consumer test against them.
- **Hashing.** A hash of a document is SHA-256 of its canonical serialization ([section 2.2](#22-shape)), as 64 lowercase hex characters. Paths, timings and the environment are excluded.

## 4. MCP servers

- **Transport.** Servers speak stdio. stdout carries only JSON-RPC frames, and logs go to stderr.
  Use the official SDK (Python `mcp` / FastMCP, Rust `rmcp`). A hand-written JSON-RPC loop needs an ADR.
- **Tool names.**
  - Format: `<namespace>_<verb>[_<object>]`, snake_case, matching `^[a-z][a-z0-9_]{2,63}$`.
  - Each server owns one namespace, recorded in the platform namespace registry (a table in the owning organization's contract repo). Two servers never share a prefix: generic prefixes such as `mesh_` or `file_` are reserved for exactly one owner.
  - Names are stable. Renaming one is a breaking change.
- **Input.**
  - Every tool declares an `inputSchema` with `additionalProperties: false`, required fields, enums and ranges.
  - The server validates input against that schema before doing anything. A violation returns `E_PARAM`. There are no silent defaults for required fields.
- **Output.**
  - Every tool declares an `outputSchema`.
  - The result's `structuredContent` is the full envelope from [section 2](#2-cli-envelope-and-exit-codes).
  - `content[0]` is the same envelope as text, for older clients.
  - `isError` equals `!ok`.
  - JSON-RPC errors are used only for protocol faults: parse error, unknown method or tool.
- **One implementation.** The CLI command and the MCP tool call the same core function. Only the adapters differ, and a test covers both adapters on the same vectors.
- **Side effects.**
  - Read-only tools set `annotations.readOnlyHint = true`.
  - Mutating tools accept `dry_run` (default `true` unless the namespace documents otherwise) and an idempotency key `op_id`. Repeating an `op_id` with the same arguments returns the stored result. Different arguments return `E_CONFLICT`.
  - Writes outside the configured root are refused with `E_PATH_TRAVERSAL`.
- **Concurrency.** A long call must not block the server's other requests. Run it in a task, or return a job id plus a `<namespace>_job_status` tool. Every tool has a timeout below the client's timeout.
- **Limits.** Default `limit` is 50 and the maximum is 200, with a `cursor` for more. Text fields are capped and `meta.truncated` is set.
- **Configuration.** The server resolves configuration as in [section 6](#6-configuration), not from the client's working directory alone. `<namespace>_status` reports the effective config sources and the state location.

## 5. Structured logging

- **Format.** Logs go to stderr as JSON lines ([schema](../schemas/log-record.v1.schema.json)), one object per line, with keys sorted.
- **Required fields.** `ts` (UTC RFC 3339 with milliseconds and `Z`), `level` (`debug|info|warning|error`), `logger` (tool name), `event` (a stable snake/dot name such as `backup.upload_failed`) and `run_id`.
- **Optional fields.** `msg`, `error_code`, `duration_ms`, and domain fields with unit-bearing names (`size_bytes`, `elapsed_ms`).
- **Duration.** When present, `duration_ms` is elapsed time in whole milliseconds, as a non-negative integer.
- **Level.** Set with `<PREFIX>_LOG_LEVEL`; the default is `warning` for CLIs and `info` for daemons.
  `<PREFIX>_LOG_FORMAT=text` MAY switch to human-readable output when stderr is a TTY. No ANSI colors when it is not a TTY (journald, files, pipes).
- **Correlation.** `run_id` is read from `<PREFIX>_RUN_ID` (or the organization-wide `<ORG>_RUN_ID`) and generated if absent. A tool passes it to every child process it starts, so one agent request can be followed across tools.
- **Errors.** Log the whole cause chain (`exc_info` in Python, `{err:#}` / `?err` with an error chain in Rust), not only the outermost message. Messages about files include the path.
- **Never log** secret values, tokens, full environment dumps, or URLs with credentials. Redaction is a shared helper with tests, not ad-hoc string replacement.
- **No `print`.** `print` / `println!` for diagnostics is forbidden; stdout belongs to the envelope.

## 6. Configuration

1. **Precedence**, highest first: command-line flag, then environment `<PREFIX>_<KEY>`, then the project file, then the user file, then built-in defaults.
2. **Project file.** `<tool>.toml` is found by walking up from the working directory to the first directory that contains it. It is not resolved relative to the working directory only.
   Every tool also accepts `--config <path>`. Services and MCP registrations MUST pass `--config` or `<PREFIX>_CONFIG` explicitly.
3. **User file.** `$XDG_CONFIG_HOME/<tool>/config.toml` (Linux and macOS) or `%APPDATA%\<tool>\config.toml` (Windows). There is one documented location, and the help text matches the code.
4. **Prefix.** Every environment variable a tool reads starts with its own `<PREFIX>_` (upper snake case of the tool name). Generic names (`STATE_DIR`, `MATRIX_TOKEN`) are not allowed.
5. **Validation.** Config files carry `schema_version`, have a schema, and reject unknown keys with `E_CONFIG`.
6. **Inspection.** `<tool> config show` returns the effective configuration as an envelope, with the source of each key and secrets redacted.
7. **Secrets.** Secrets never live in repo files or in the project config. Config refers to them by environment variable name or by a credential file outside the repository.
   A tool MUST NOT read another tool's credential store directly. It calls that tool's documented command.

## 7. Paths, state and real data

- **Code.** Code and docs contain no absolute personal paths, host names, account names or client names. Use placeholders such as `<DATA_DIR>` and configuration.
- **Real data** (measurements, client projects, production outputs) stays outside git. It is reached through `<PREFIX>_DATA_DIR` or config.
  - Tests use small synthetic fixtures generated in a temporary directory.
  - `repo-standard data` (the `just data` task) enforces this in CI.
  - Any external evidence a test relies on is described by a provenance record: anonymous id, SHA-256, owner, and how to obtain access.
- **State, cache and temporary files.**
  - State goes to `$XDG_STATE_HOME/<tool>/`, cache to `$XDG_CACHE_HOME/<tool>/`, and temporary files to a tool-owned temporary directory that is removed on exit.
  - Audit logs go to the state directory, never into the user's data directory.
- **Writing outputs.**
  - Never overwrite without an explicit flag; the refusal is `E_OUTPUT_EXISTS`.
  - Write to a staging path on the same filesystem, verify by reading back, then publish with an atomic rename.
  - A failure keeps the previous result.
- **Queues and archives.**
  - Partition by id prefix (`ab/cd/<id>`) so no single directory, local or remote, grows past about 1000 entries.
  - Retention is explicit and documented.
  - One failing item MUST NOT block the rest of the queue: process the others, apply backoff per item, and report the failed ones.
- **Encodings.**
  - Files the platform writes are UTF-8 with LF.
  - Files in external formats are read and written with the encoding the format requires (for example, a legacy format that requires cp1252). The encoding is named explicitly, and undefined bytes are an error, never silently replaced.

## 8. The Python and Rust boundary

| Use | When | Rules |
| --- | --- | --- |
| **Process + JSON** (CLI envelope, JSON lines over stdin/stdout, or MCP). This is the default. | Different repositories or release cycles. Crash or memory isolation needed. Long-running or native-heavy work. Calls less frequent than about 100 per second. | Envelope from [section 2](#2-cli-envelope-and-exit-codes). Wire types defined by JSON Schema. A supervisor enforces time, memory and output limits, kills the whole process group or job object, and validates the result after the worker returns. |
| **PyO3 / maturin extension** | A measured hot path. Fine-grained calls. Large numeric buffers that need zero-copy (NumPy). Same repository and release. | `abi3` wheels. No panic crosses the FFI boundary: `Result` maps to a Python exception carrying an `ErrorCode`. Release the GIL for long work. Validate dtype, shape, contiguity and index ranges. Ship `.pyi` stubs and `py.typed`. Parity tests against a reference implementation. Never commit built `.so` / `.pyd` files. |
| **Shared library (cdylib) via ctypes or cffi** | Avoid. | Needs an ADR. |

Wire types have one source of truth, the JSON Schema. Rust uses `serde` structs and Python uses `TypedDict` or dataclasses. Both sides are tested against the same golden vectors.
Adapters between agents, or between an agent and a tool, use a typed status enum from the shared catalog, defined once in a schema and not by hand in each language.

## 9. Versioning and compatibility

- **Versions.** Each published tool, crate or package uses SemVer and tags releases `vX.Y.Z`.
- **Public surface** (anything here changing incompatibly is a breaking change):
  - CLI commands, flags and envelope `data` fields
  - error codes and their exit classes
  - MCP tool names and schemas
  - JSON Schemas
  - config keys and environment variables
  - library APIs
- **Breaking changes** need an ADR, a major version, and a `### Breaking` entry in `CHANGELOG.md` ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/)).
  Deprecated flags and fields keep working for at least one minor release and log `event = "deprecation"`.
- **Lockfiles.** Applications commit `uv.lock` / `Cargo.lock`. Python floor and Rust MSRV are declared (`requires-python`, `rust-version`).
- **Contract version.** This contract is `platform-contract/1`. A repository states the version it implements in `AGENTS.md`. A new major version of the contract comes with a migration note.

## 10. Task runner

Every repository exposes the same [`just`](https://just.systems/) recipes. A recipe that does not apply prints `skip: <reason>` and succeeds.

| Recipe | Does |
| --- | --- |
| `just check` | Everything CI gates on, fast checks first: `fmt-check lint typecheck test contract docs`. |
| `just test` | Unit and integration tests for all languages. |
| `just fmt` / `just fmt-check` | Format in place / verify formatting. |
| `just lint` | Ruff and Clippy, with warnings treated as errors. |
| `just typecheck` | mypy (strict). |
| `just contract` | Contract tests, after building the binaries they need. |
| `just docs` | Link and anchor check, `AGENTS.md` size, `llms.txt` coverage, data policy. |
| `just deny` / `just secrets` | Supply chain (cargo-deny) and secret scan (gitleaks). |

Heavy steps (Rust builds, large test suites) MAY run under a memory cap. This template uses `just heavy=1 check`, which wraps cargo in `systemd-run --user --scope -p MemoryMax=8G`.

## 11. Contract tests between repositories

1. **CLI parity.** When the same behavior exists in two languages or two tools, one test runs both on the same cases and compares the exit code and the normalized envelope.
   Normalization replaces `meta.duration_ms`, `error.message` and `error.hint`.
2. **Producer vectors.** The producing repository publishes golden vectors with each release. Consumers run them in CI against the pinned version and the producer's latest tag (the latter as a non-blocking nightly job).
3. **MCP surface.**
   - Call `tools/list`, then check the name regex, that every input schema is strict, and that every tool has an output schema.
   - Call each tool with an invalid argument and expect an `E_PARAM` envelope with `isError = true`.
   - Compare the tool list with a committed snapshot, so a deployed binary that differs from the source is detected.
4. **External dependency shims.** Wrap each external program (sync tools, solvers, agent CLIs) behind an interface, and test it with a fake executable that emits each documented exit code and stderr.
   The tests cover classification, retry and backoff, partial failure (one bad item, many good ones) and pagination limits (for example, more than 1000 entries in one listing).
5. **Error catalog.** Test each language's error enum against the managed catalog and any local
   codes. Python tests can use `repo_standard.error_codes.load_error_catalog(repo_root)`.

## 12. Adoption levels

Existing repositories adopt the contract in steps. CI runs in warning mode (`CI_WARN_ONLY=true`) until level 3.

| Level | Content |
| --- | --- |
| L0 Docs | `AGENTS.md`, `CLAUDE.md`, `llms.txt`, `CONTRIBUTING.md`, `SECURITY.md`, issue and PR templates, labels, `justfile` with the shared names. |
| L1 CI (warn) | Format, lint, type check, tests, data policy and secret scan in CI, non-blocking. Baseline counts recorded. |
| L2 Interfaces | New and changed commands emit the envelope (or `--json` on legacy text CLIs). Error catalog. JSON-lines logs. Config with prefix and `config show`. |
| L3 Gates | CI blocking. mypy strict and Clippy pedantic on new modules, with per-module allowances for legacy code that only shrink. |
| L4 Cross-repo | Producer vectors, consumer pins, MCP surface snapshot, nightly compatibility job. |
