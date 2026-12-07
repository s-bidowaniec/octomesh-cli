# Changelog

All notable changes are recorded here ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/), [SemVer](https://semver.org/)).

## [Unreleased]

### Added

- `octo ask --model <name>` and `--queue-timeout <secs>`, plus the optional `model` and `queue_timeout_secs` arguments of `mesh_ask`, set the model and the queue wait for a single request. A model override needs a single-peer target whose adapter can select a model and whose configured args carry no model flag. The queue timeout must be in 1..=86400 seconds. Rejected `model` and `queue_timeout_secs` values are `invalid_request` errors of the CLI error contract (exit 2), and MCP errors carry the same code. Malformed, negative and overflowing CLI values, and MCP `null` values, are rejected the same way; MCP accepts integral numbers such as `1.0`. Job event logs record whether a model override was used, not the model name. Rate limits (and quick-mode timeouts) on an override model cool down only that model on the peer. The cooldown is checked in the slot-granting transaction together with the live `max_concurrent`, so queued requests honor both; the last candidate waits out a model cooldown that ends within the queue budget, like a peer cooldown. The database keeps only a SHA-256 digest of the model name and drops expired entries. `octo reset` clears peer and model cooldowns in one transaction. The per-request queue timeout replaces the job's single shared queue budget: worker startup, including SQLite lock waits, is charged to it once and every candidate peer shares the rest. Startup, including peer registration, retries the SQLite lock in short waits for the remaining budget instead of SQLite's 5 s default, so any valid `queue_timeout_secs` works and a cancellation during startup ends the job as `cancelled`. Adapter errors that echo a submitted model name store and return it masked.
- `octo job wait <id> [--timeout SECS] [--interval MS]` blocks until a job is
  terminal. It exits 0 on success, 5 on failed, cancelled or interrupted, and
  124 when the wait times out (the status then carries `"wait_timed_out": true`).
- `octo ask` and `octo job` failures print one JSON object on stdout,
  `{"schema_version":"cli-error/1","error":{"code","message","config","db"}}`,
  and exit with a class code: 2 invalid request, 3 invalid or unknown job id,
  4 peers unavailable or queue timeout, 1 invalid config or anything else.
  The object is versioned by `schemas/cli-error.v1.schema.json`; ADR 0002
  records its deviation from the shared envelope. Usage errors for these
  commands, including a missing `job` subcommand, use the same object
  (exit 2). MCP job and `mesh_ask` errors, including early argument
  validation, carry the same code. An unknown job id names other stores that
  hold the job, including the pre-upgrade `./.octomesh/state.db` store.
- `octo status` prints the config, database and jobs paths with their source;
  `octo status --json` returns the same data plus peers, each with
  `configured` (false for blackboard rows that the config does not define).
- Repository conformance now uses repo-standard/1, pinned to agent-repo-template v1.0.0rc17. The Stage A1 quality gate retains the existing adapter and Rust suites.

### Changed

- **Breaking:** `octo ask` and `octo job` failures exit 2, 3 or 4 (was 1) and
  print the error object on stdout (was empty). Test for a non-zero exit
  instead of `== 1`, and check the exit status before reading a quick
  answer from stdout. See ADR 0002 for the full migration.
- **Breaking:** config resolution now finds the nearest enclosing directory
  with `octomesh.toml` (after `./octomesh.toml` and `$OCTOMESH_CONFIG`, before
  the global config). Commands run in a subdirectory of a workspace now use
  that workspace's config and `.octomesh/state.db` instead of the global or
  `./.octomesh` ones. `--config` and `$OCTOMESH_CONFIG` still take
  precedence. A former default store (the global `state.db` or
  `./.octomesh/state.db`) that still holds messages, tasks, handoffs or jobs
  keeps being used, with a stderr warning and the status source `legacy`,
  until `--db` / `$OCTOMESH_DB` selects a store or the former store is moved
  away; an upgrade never silently switches a caller to an empty store.
  When the workspace store is chosen instead, the choice is recorded in
  `<workspace>/.octomesh/implicit-store-choices`, so a later write to the
  former store does not move the caller or make its running jobs unknown.
  The record is scoped to that former store, so another config profile using
  the same directory with its own populated global store keeps that store.
  A store pinned with `--db` / `$OCTOMESH_DB` but no `--config` keeps the
  global config it was routed by before (with a stderr warning), whatever its
  path, including the workspace's `.octomesh/state.db`, so a pinned script
  never sends a job to a different peer after the upgrade.
  With a config found in the current or an enclosing directory, the adapter
  runner starts in that config's directory and a relative
  `adapter_runner_dir` resolves against it, so a workspace-relative runner
  (`uv run --project adapters`) works from any subdirectory, for the CLI,
  MCP and detached jobs alike. A relative `--working-dir` still resolves
  against the invocation directory; `--config`, `$OCTOMESH_CONFIG` and the
  global config keep the invocation directory as the runner base.
  Running jobs are unaffected because workers use the paths stored with the
  job.
- **Breaking:** `octo ask --readonly --mode agent` and MCP `mesh_ask` with
  `readonly: true` and `mode: "agent"` are rejected (`invalid_request`,
  exit 2) instead of silently running a synchronous quick request without a
  job id and exiting 0. An inherited `OCTOMESH_READONLY=1` still forces quick
  mode, now with a CLI stderr warning or a `warning` field in the `mesh_ask`
  result.
- A running `mcp-serve` uses one configuration for status, quick requests and
  detached jobs: the one it loaded at start. Agent jobs carry that
  configuration to their worker instead of re-reading the file, so an edit
  cannot change a job's peers, roles or working-directory rules. The only
  exception is `max_concurrent`, which admission keeps reading live from the
  selected config path (see Fixed), so a running `mcp-serve` and its jobs
  honour a limit lowered after they started. `mesh_status` sets
  `config_reload_pending` once the file changed on disk (restart to apply),
  names an invalid edit in `config_reload_error`, reports the live
  `max_concurrent`, and marks each peer row with `configured`. Jobs queued by
  an older binary still read the config file.
- Detached workers and nested callbacks receive the config path as selected
  (symlinks unresolved), so a callback after a switched `octomesh.toml`
  symlink reads the new file. A config that is not a regular file (FIFO,
  `--config <(...)`) is read once; live capacity keeps its loaded limits.
  Implicit config locations (`./octomesh.toml`, enclosing directories,
  global directories) accept such streams too, as before ancestor discovery,
  instead of falling through to another config. `mesh_status` reports a
  regular startup config that was replaced by a stream as a pending edit.
- Detached jobs keep config and database paths and the submitting process's
  current directory (the runner directory) when they are not UTF-8 (stored
  as raw bytes; older string documents still decode), and nested callbacks
  receive `OCTOMESH_CONFIG`, `OCTOMESH_DB`, `OCTOMESH_RUNNER_DIR` and
  `OCTOMESH_BIN` byte for byte. The agent working directory (`--working-dir`
  after resolution) must still be a UTF-8 path; a non-UTF-8 one is rejected
  with `invalid_request`.
- A closed stdout no longer makes `octo ask` or `octo job` panic with exit
  101: the error object and `job wait` status are written fallibly, a failed
  write costs one stderr line, and the chosen exit status is kept.
- Adopt repo-standard v1.0.0rc18 and declare Rust 1.96 as the Cargo MSRV.
- `Blackboard::is_peer_available` takes the peer capacity as an argument.

### Security

- Config parse errors report only the file, line and column. The TOML
  parser's message, which quotes the offending source line, is no longer
  printed on stdout or stderr.

### Fixed

- Admission reads `max_concurrent` live from the config file, so raising it
  admits queued jobs without waiting for a slot to be released.
- Queued jobs are admitted by queue rank instead of only at the queue head. A
  worker with a stale lower capacity no longer blocks later jobs, and quick or
  `failover_when_busy` claims use spare slots beyond the queue.
- A queued job on the last candidate waits out a cooldown that ends within its
  queue budget instead of failing at once. Longer cooldowns fail fast with the
  cooldown end and the peer's health state in the attempt detail
  (`PeerAttempt.cooldown_until`). A skipped peer's stored error is no longer
  copied into another job's attempt detail or tracing output.
- A single agent-mode timeout no longer puts the whole peer on cooldown; three
  consecutive agent-mode timeouts on a peer start its configured cooldown. A
  rate-limit reset hint (`Resets in 4m59s`, `retry after 2h`) extends the
  cooldown, capped at seven days.
- Concurrent failures on one peer keep the cooldown that ends last and its
  error, so a later failure without a reset hint cannot shorten it. An auth
  failure still takes precedence.
- `queue_timeout_secs` is one budget per job across all candidate peers.
- **Behaviour change:** the default `queue_timeout_secs` rises from 300 to
  1800 seconds, so configs that do not set it queue agent jobs up to six
  times longer. Set `queue_timeout_secs = 300` to keep the old limit.
- Queued workers back off from 100 ms to 1 s between claims and retry SQLite
  busy or locked errors instead of failing the job. Each claim waits at most
  250 ms for the SQLite write lock, so a queued job honours its deadline and
  cancellation under lock contention, and a wait for a cooldown wakes at the
  cooldown end.
- Admission reads and parses the config before it takes the DB connection
  or the SQLite write lock. Inside the write transaction it only stats the
  config path, and when the file changed while the claim waited, it rolls
  back, reloads and retries, so a lowered limit is honoured. A slow or
  stalled config read no longer blocks other writers. A config path that
  resolves to a FIFO or another non-regular file is a reload failure and
  keeps the last good value.
- A job whose queue entry for an earlier peer survived a failed withdrawal
  gets a fresh ticket on the next peer instead of overtaking its waiters.
- The live capacity follows a retargeted config symlink and a file replaced
  with the same size and modification time; it compares file content.
- A queued claim never grants a lease after its queue deadline, also when it
  waited for this process's DB connection or the capacity read was slow. A
  claim without a queue entry no longer waits for the lock past its budget.
- `octo reset` clears timeout strikes and peer health in one transaction.
- Timeout strikes recorded before another health update (for example a
  reset by an older binary on a shared DB) are discarded. This is best
  effort; upgrades require a stop and switch, and old and new binaries on
  one DB are not supported (see `docs/native-agents.md`).
- A queued claim whose lease write or commit crosses its queue deadline
  rolls back or releases the lease and never starts the adapter.
- A claim without a queue entry bounds its wait for this process's DB
  connection by its lock wait, and withdrawing a queue entry waits at most
  250 ms for the connection; a leftover entry expires or is pruned.
- `mesh_status` returns `last_error` as `null`; it held another job's
  adapter output.
- `octomesh.toml.example` sets `queue_timeout_secs = 1800`, matching the new
  default.
- Paths that are not valid UTF-8 (`--db`, `--config`, the working directory)
  no longer crash JSON output with exit 101; they are printed with U+FFFD
  replacement characters.
- A `--config` or `--db` without a value no longer reports the next option
  (for example `--mode`) as the path in a usage error. A value bound with `=`
  (`--db=-state.db`) is reported verbatim even when it begins with `-`.
- A running `mcp-serve` keeps accepting and running agent jobs after its
  config file is removed; the path is resolved once at start.
- A job directory that exists but cannot be accessed (for example a
  permission error) is reported as an `internal` error instead of
  `unknown_job`.
- Update bundled SQLite to address RUSTSEC-2026-0459 and replace the yanked
  `pin-project-lite` version in the lockfile.
