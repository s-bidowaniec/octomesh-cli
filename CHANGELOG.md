# Changelog

All notable changes are recorded here ([Keep a Changelog](https://keepachangelog.com/en/1.1.0/), [SemVer](https://semver.org/)).

## [Unreleased]

### Added

- `octo ask --model <name>` and `--queue-timeout <secs>`, plus the optional `model` and `queue_timeout_secs` arguments of `mesh_ask`, set the model and the queue wait for a single request. A model override needs a single-peer target whose adapter can select a model and whose configured args carry no model flag. The queue timeout must be in 1..=86400 seconds. Rejected `model` and `queue_timeout_secs` values exit with code 2 and `invalid_request`, and MCP errors carry the same identifier; other request errors keep their existing message and exit code. Malformed, negative and overflowing CLI values, and MCP `null` values, are rejected the same way; MCP accepts integral numbers such as `1.0`. Job event logs record whether a model override was used, not the model name. Rate limits (and quick-mode timeouts) on an override model cool down only that model on the peer. The cooldown is checked in the slot-granting transaction together with the live `max_concurrent`, so queued requests honor both; the last candidate waits out a model cooldown that ends within the queue budget, like a peer cooldown. The database keeps only a SHA-256 digest of the model name and drops expired entries. `octo reset` clears peer and model cooldowns in one transaction. The per-request queue timeout replaces the job's single shared queue budget: worker startup, including SQLite lock waits, is charged to it once and every candidate peer shares the rest. Startup, including peer registration, retries the SQLite lock in short waits for the remaining budget instead of SQLite's 5 s default, so any valid `queue_timeout_secs` works and a cancellation during startup ends the job as `cancelled`. Adapter errors that echo a submitted model name store and return it masked.

- Repository conformance now uses repo-standard/1, pinned to agent-repo-template v1.0.0rc17. The Stage A1 quality gate retains the existing adapter and Rust suites.

### Changed

- Adopt repo-standard v1.0.0rc18 and declare Rust 1.96 as the Cargo MSRV.
- `Blackboard::is_peer_available` takes the peer capacity as an argument.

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
- Update bundled SQLite to address RUSTSEC-2026-0459 and replace the yanked
  `pin-project-lite` version in the lockfile.
