<!-- Managed by agent-repo-template 1.0.0rc17. Do not edit; request changes upstream. -->
# Coding style for humans and LLM agents

These rules make code easy to read in small pieces, safe to change without hidden context, and quick to verify.
They apply to Python and Rust. Where tooling can enforce a rule, the configuration in this repository already does (`pyproject.toml`, `clippy.toml`, `Cargo.toml` `[workspace.lints]`).

## Language

- **English everywhere.** Code, identifiers, comments, docstrings, documentation, `AGENTS.md`, commit messages, issues, PRs, labels, CLI help and messages, and log events are all in English.
- **Exception: external domain vocabulary keeps its original spelling** when it names something defined outside this codebase. Examples are a solver's parameter names, column names of an external file format, and official regulation terms.
  Wrap such terms in an English identifier and keep the original only as a literal at the boundary. For example, `roughness_class = record["RauheitsKlasse"]`.
- Record domain terms and their translations in `docs/glossary.md`.

## Size and shape

| Limit | Python | Rust | Enforced by |
| --- | --- | --- | --- |
| File | 400 lines soft, 800 hard | 400 / 800 | review; `tools/check_docs.py` can be extended |
| Function | 40 statements, complexity 10, 6 arguments | 80 lines, cognitive complexity 15, 6 arguments | Ruff `PL`/`C90`, Clippy |
| Line | 100 characters | 100 | Ruff, rustfmt |

- One module has one responsibility. Its first line (module docstring or `//!`) states that responsibility.
- Separate the **pure core** (computation, no I/O) from **adapters** (CLI, MCP, files, network, subprocess). Tests exercise the core directly.
- When a file reaches its limit, split it by responsibility before adding to it. Do not split by "part 1 / part 2".

## Types

- **Python.** Use `mypy --strict` and fully annotate public and private functions. Prefer `@dataclass(frozen=True, slots=True)` for records, `StrEnum` for closed sets, `NewType` for ids, and `TypedDict` for JSON shapes. Do not use `Any` in public signatures; use `cast` only with a comment saying why.
- **Rust.** Use `clippy::pedantic` at warn level and `-D warnings` in CI. `unsafe_code = "forbid"` unless an ADR allows it. Use newtypes for ids and units, and enums instead of boolean flags or strings.
- Put units in names: `length_m`, `area_m2`, `timeout_s`, `size_bytes`.

## Errors

- **Errors are values with codes.**
  - Python raises one domain exception type (`ToolError(code, message, hint=, context=)`).
  - Rust returns `Result<T, ToolError>`, with `thiserror` for library error enums. `anyhow` is acceptable only in a binary's `main`, and the error is mapped to a code before exit.
- No `unwrap()`, `expect()` or `panic!` on data paths. In tests and on proven invariants they are fine, with a comment explaining the invariant.
- No bare `except:` and no `except Exception: pass`. Catch narrowly, add context, and re-raise. Only the process boundary catches broadly ([PLATFORM_CONTRACT](PLATFORM_CONTRACT.md#24-boundary-rules)).
- Never swallow an external program's stderr. Capture it and attach a redacted tail to the error context.
- Classify external failures by exit code or typed status, not by searching output text.

## No hidden behavior

- **No import-time side effects.** No I/O, environment mutation, logging configuration or network access at import or module initialization.
- **No global mutable state.** Configuration is passed in explicitly; registries are built explicitly.
- **No magic.** No monkey-patching, dynamic attribute injection, `eval`, or implicit plugin discovery without an ADR. No reflection-based dispatch where a `match` would do.
- **Arguments, not environment.** Functions do not read `os.environ` / `std::env` deep inside the core. The adapter reads configuration once and passes it in.
- **Report every write.** A function that writes files says so in its name or docstring (`write_*`, `publish_*`) and returns the paths it wrote.
- **No logging in libraries' hot paths.** Use structured events at boundaries.

## Determinism and idempotency

- Same input gives the same output bytes. Sort keys and collections before output, use canonical JSON, pin random seeds, and never embed timestamps or absolute paths in results that are hashed or compared.
- Commands that change state are idempotent, or take an operation id (`op_id`) so a retry is safe.
- Write outputs atomically: staging, then verify, then rename. Never leave half-written files at the final path.

## Logging and output

- Use the logging framework (`logging` with the JSON formatter, `tracing` in Rust), never `print` / `println!` / `dbg!`. Ruff `T20` and Clippy `print_stdout` / `dbg_macro` enforce this.
- stdout carries only the envelope or MCP frames. Everything else goes to stderr.
- Event names are stable (`backup.upload_failed`). Messages may change.

## Files and encodings

- Open every text file with an explicit encoding. In Rust, decode explicitly.
- The platform writes UTF-8 without BOM and with LF line endings (`.editorconfig`, `.gitattributes`).
- External formats are read and written with the encoding they require, named in one constant per format. For example, a legacy format that requires cp1252 has `LEGACY_FORMAT_ENCODING = "cp1252"`.
  Decode strictly: undefined bytes raise an error with the byte offset. Never use `errors="replace"` or lossy decoding for data that will be written back.
- Use `pathlib.Path` / `std::path::Path`, never string concatenation. Paths in output are what the caller passed, or explicitly resolved, never machine-specific absolutes in committed fixtures.

## Documentation in code

- Public functions, classes and modules get a docstring or rustdoc with: what it does, its arguments and units, errors (with codes), and a short **example** that runs as a doctest (`--doctest-modules`, `cargo test --doc`).
- Comments explain **why** (constraints, invariants, links to ADRs or issues), never what the next line does.
- `TODO` comments name an issue: `TODO(#123): …`. Clippy `todo` is denied.

## Tests first

1. Write a test on the public interface that expresses the expected behavior, including refusals (error code and exit code). Run it and see it fail for the right reason (RED).
2. Make the smallest change that passes (GREEN), then run the full suite.
3. Refactor with the suite green. Mention the RED and GREEN results in the PR.

- Fixtures are small, synthetic and generated in `tmp_path` / `tempfile`. No real data in git.
- Each bug fix adds a regression test that reproduces it in its smallest form.
- Tests are deterministic, parallel-safe, and do not depend on the network, the home directory, or the order in which they run.
- Contract tests ([PLATFORM_CONTRACT](PLATFORM_CONTRACT.md#11-contract-tests-between-repositories)) pin shapes that other repositories depend on.

## Naming

| Thing | Python | Rust |
| --- | --- | --- |
| Modules and files | `snake_case.py` | `snake_case.rs` |
| Types | `PascalCase` | `PascalCase` |
| Functions and variables | `snake_case` | `snake_case` |
| Constants | `UPPER_SNAKE` | `UPPER_SNAKE` |
| CLI commands and flags | `kebab-case` (`read-text --dry-run`) | same |
| MCP tools | `<namespace>_<verb>_<object>` | same |
| Error codes | `E_UPPER_SNAKE` | enum `PascalCase`, wire `E_UPPER_SNAKE` |
| Env vars | `<PREFIX>_UPPER_SNAKE` | same |

Prefer full words to abbreviations (`element_count`, not `ec`). Boolean names read as predicates (`is_closed`, `has_header`).

## Dependencies

- Prefer the standard library and well-known, maintained libraries. Every new runtime dependency is justified in the PR and must pass `cargo deny` / the license allowlist.
- Pin through lockfiles. Never vendor a dependency without an ADR.

## Commits and pull requests

- One logical change per PR, small enough to review in one sitting (as a rough guide, under 400 changed lines excluding generated files).
- Commit messages are in the imperative mood ("Add read-text command"). The body explains why.
- Generated files, lockfiles and formatting-only changes go in separate commits.
