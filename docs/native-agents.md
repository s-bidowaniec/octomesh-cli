# Native agent jobs

Use quick mode for a synchronous answer or review. On Unix, send the
following arguments to `mesh_ask` to run a longer job in the peer's own
CLI harness.

```json
{
  "target": "coder",
  "prompt": "Run the tests and commit the fix in this worktree.",
  "caller": "human",
  "depth": 1,
  "mode": "agent",
  "working_dir": "/absolute/path/to/allowed-worktree"
}
```

The working directory must exist. Relative paths resolve from the
submitting OctoMesh process's current directory. Each attempt starts the
native CLI there. The adapter runner has its own directory. With a
workspace config (`./octomesh.toml` or one in an enclosing directory) it
defaults to the config's directory and a relative `adapter_runner_dir`
resolves against it; with `--config`, `$OCTOMESH_CONFIG` or the global
config both use the mesh's startup directory. Set `adapter_runner_dir` if
the adapter installation is somewhere else.

`mesh_ask` returns the `job_id` and the initial state immediately. Pass
`{"job_id":"<id>"}` to `mesh_job_status` or `mesh_job_result`. A result
request returns the current status and a null `outcome` until the job
finishes. A successful outcome includes the resolved peer, its response,
and the attempts. The job ID also serves as the task ID in the blackboard.

Call `mesh_job_cancel` with the same ID to request cancellation. Poll for
`cancelled` or another terminal state if the job completed concurrently.
Cancelling or timing out an attempt terminates its process group. With
`agent_memory_max` configured, OctoMesh also stops the attempt's systemd
user scope. Processes that detach from both can outlive that attempt.
Each delegated job has its own ID and cancellation lifecycle.

For the default state DB, files live in `.octomesh/state.db.jobs/<id>/`.
For a custom DB outside `.octomesh/`, the job directory is in a
`.octomesh/` subdirectory next to that DB. `status.json` holds the state,
`events.jsonl` records peer attempts and their outcomes, and `result.json`
holds the final response or error. These files are local to the host.
An interrupted worker is reported on the next poll. Any result it already
published remains available.

## Peer concurrency and queueing

Each peer has its own pool of expiring leases. Set `max_concurrent` under
the peer to size the pool. It defaults to 2 for the peer named `codex` and
1 for other peers. A running job or quick request owns a stamped lease
for its current peer and can release only that lease. Retries renew it.
After a worker crash the lease expires at the attempt deadline plus
30 seconds of cleanup grace.

Detached workers and nested callbacks receive the config path as it was
selected, with symlinks unresolved, so a callback reads the file that path
names when the callback starts, and admission reads the live
`max_concurrent` (below) through the same path. A config that is not a
regular file, such as a FIFO or `--config <(...)`, is read once and its
limits stay fixed for that process. A stream placed at an implicit config
location (`./octomesh.toml`, an enclosing directory or a global config
directory) is selected like a regular file there; resolution never skips it
for another config. Config paths that are not UTF-8, such as a symlink alias
with a non-UTF-8 name, reach detached workers and nested callbacks byte for
byte.

Agent workers join a persistent FIFO queue on the first eligible peer
in the order they reach that peer's queue.
Admission and lease acquisition are atomic across processes. A queued job
is admitted when the occupied slots plus the live queue entries ahead of it
are below the peer's `max_concurrent`. Quick requests and
`failover_when_busy` claims take a slot only when the occupied slots plus
all live queue entries are below that limit, so they never overtake queued
jobs. Otherwise they try the next peer.
Set `failover_when_busy = true` to let agent requests also try later peers
immediately. Caller exclusions and active cooldowns still apply.

`max_concurrent` is live: waiting workers re-read the config file through
the path it was loaded from, without resolving symlinks, and parse it again
when its content changes. Raising the limit admits queued jobs at once.
Lowering it stops further admissions until the running jobs drop below the
new limit. Retargeting a symlinked config or replacing the file in place
both take effect. The file is read before a claim takes the state DB's
write lock; inside the transaction the claim only checks that the file is
unchanged, so a slow config read never blocks other writers. If the path
cannot be read or parsed, or resolves to something other than a regular
file (such as a FIFO), the last good value is kept. All other settings are
fixed when a job starts.

`queue_timeout_secs` defaults to 1800. It is one budget per job, shared by
every candidate peer in a role chain. A request can set its own budget with
`octo ask --queue-timeout <secs>` or the `mesh_ask` argument
`queue_timeout_secs`; worker startup, including SQLite lock waits, is charged
to the budget once. A candidate reached after the budget
is spent gets one immediate claim and is then skipped.
Jobs start `queued`, become `running` on admission, and finish as
`succeeded`, `failed`, `cancelled`, or `interrupted`. A later peer
attempt may put a job back in `queued`. A queue timeout fails the job.
Cancelling a queued job withdraws its queue entry without starting an
attempt. Admission removes expired entries and skips queue entries whose
worker lock has been released, preserving FIFO order for live jobs.

A cooled-down peer is skipped when a later candidate exists. On the last
candidate, an agent job waits out a cooldown that ends within its queue
budget (event `cooldown_wait`); a longer cooldown, or an unhealthy peer
without an expiry, fails the job at once. The attempt detail then names the
cooldown end and the peer's health state, for example
`Peer on cooldown until <time> (rate_limited)`. The error that started the
cooldown came from another job, so it stays only in that job's own result.
It is never copied into another job's result or logs. `octo status` does not
print it, and `mesh_status` returns `last_error` as `null`.
A rate-limit error that carries a reset
hint such as `Resets in 4m59s` extends the cooldown to that time, capped at
seven days. When several jobs on one peer fail at once, the cooldown that
ends last is kept, together with its error, and an auth failure takes
precedence over a rate limit.
A single agent-mode timeout does not start a cooldown, because one slow
run says nothing about the peer. After three consecutive agent-mode
timeouts on a peer (across jobs, with no other outcome in between) the peer
is rate limited for its `cooldown_secs`, and the count starts again. So a
peer that keeps hanging is taken out of rotation for a bounded time, not
indefinitely. Any other outcome on the peer, and `octo reset`, clears the
count. A quick-mode timeout still starts a cooldown at once.

Admission waits at most 250 ms for another process's SQLite write lock per
claim and then retries. A queued job never waits past its queue budget for
the lock or for this process's DB connection, and it is never admitted
after the budget has run out. Cancellation is checked between claims. A
claim without a queue entry retries lock contention for at most 5 seconds.

### Queue timeout default

**Behaviour change:** the default `queue_timeout_secs` is 1800 seconds (it
was 300). A config that does not set it now lets an agent job wait up to 30
minutes for a slot or a short cooldown before it fails with a queue
timeout. Set `queue_timeout_secs = 300` to keep the old limit.
`octomesh.toml.example` sets 1800, matching the default.
`octo status` and `mesh_status` show each peer's occupied slots,
configured capacity, and current queue length. The blackboard is shared, so
both also list peers registered by other configs; `configured: false` marks
a row that the active config does not define.

A job runs under the configuration that admitted it. The submitting process
stores that configuration (peers, roles, capacities, `deny_paths`) with the
pending job in the private job directory, and the worker routes with it
instead of re-reading `octomesh.toml`. A long-lived `mcp-serve` therefore
serves one configuration for `mesh_status`, quick requests and agent jobs
until it restarts; `mesh_status` reports `config_reload_pending` after the
file changes. Replacing a regular startup config with a FIFO or another
stream also counts as a pending edit, with a `config_reload_error` that
names only the path; the probe never blocks on the stream. A server started
from a stream reports no pending edit, because the stream cannot be read
again. The worker deletes the stored request when it starts. Jobs
queued by an older binary have no stored configuration and still read the
file.

## State DB upgrade

The first open with the new binary automatically migrates the SQLite
schema to version 2. Existing cooldowns and history are preserved.
The `peer_timeouts` table, which counts consecutive agent-mode timeouts,
is created on open when missing; older binaries ignore it.
Active legacy reservations count as occupied slots until their original
deadline.

Upgrade with a stop and switch. All processes sharing the DB must run the
same binary; consistent admission and timeout-strike counting are
guaranteed only then, and running old and new binaries side by side on one
DB is not supported:

1. Drain old workers until no job is `queued` or `running`, and stop
   long-lived `octo mcp-serve` processes.
2. Replace every entry point that runs the old binary: the vendor MCP
   settings, shell aliases, `OCTOMESH_BIN` and scripts that call `octo ask`
   or `octo reset`.
3. Back up the DB, then start the new binary.

An older binary cannot clear the timeout count. A strike records the peer's
health timestamp, and the next timeout discards strikes made before a
health update. This is a best effort only: an older binary's reset, or its
success on a ready peer, updates that timestamp and ends the run, but its
success while another job's cooldown is active leaves the timestamp
unchanged, so earlier strikes survive and a later timeout can start a
cooldown sooner than three in a row. Use the stop and switch.

For a rollback, stop the new processes and restore the backup taken before
the upgrade. Keeping the upgraded DB with the older binary is not
supported: the older binary ignores `peer_timeouts`, and strikes left over
from before the rollback are discarded after a later upgrade only if the
older binary updated that peer's health timestamp in the meantime. Run
`octo reset` after such a later upgrade to clear them.

## Routing and filesystem access

- Agent mode skips D-Bus peers. HTTP 5xx responses (including 504 Gateway
  Timeout) and overload from native CLI adapters retry on the same peer
  up to twice, with 250 ms and 500 ms delays and no cooldown. Quick-mode
  execution timeouts, repeated agent-mode timeouts (see above), auth
  failures, and rate limits start a peer cooldown and
  proceed to failover. After retries are exhausted or a peer returns
  another error, role routing tries the next eligible peer. Any edits
  from an earlier attempt remain in the working directory when a request
  retries or fails over.
- For nested calls, register `octo mcp-serve` in the vendor's MCP settings
  or have the agent invoke `"$OCTOMESH_BIN" ask …` from its shell. Preserve
  the inherited environment when launching the MCP server or CLI. The
  router propagates the config, state DB, current peer, ancestors, and
  depth even when the child agent uses a different working directory.
  The last entry in `OCTOMESH_CALLER_CHAIN` overrides both CLI `--caller`
  and MCP `caller` when the chain has entries.
  The vendor's native MCP settings and project trust still apply.
- `deny_paths` contains absolute paths. OctoMesh rejects a working
  directory inside a denied path, resolving symlinks before the check.
  It adds the same paths to the prompt as hard rules. Native agent
  processes run with the local user's permissions. Enforcing a deny list
  at filesystem access time requires host-level isolation.
- `readonly: true` forces quick mode and the short timeout. A request that
  also sets `mode: "agent"` explicitly is rejected as `invalid_request`. The
  native adapters choose their read-only permissions and omit custom CLI
  arguments for those requests. Callbacks inherit the read-only setting
  (`OCTOMESH_READONLY=1`), which turns an agent request into a quick one with
  a warning.
  D-Bus reviews retain their prompt-based read-only instructions.

## Vendor CLI options

| Peer | Verified agent flags |
|---|---|
| Codex | `codex -a never exec -s danger-full-access -m <model>`. The default agent model is `gpt-6.2-sol`. |
| Claude Code | `claude -p … --permission-mode bypassPermissions`. |
| Mistral Vibe | `vibe --prompt … --trust --agent auto-approve --auto-approve`. |
| Antigravity | `agy --print … --mode auto --dangerously-skip-permissions`. |

These are the defaults verified with the installed CLIs' help. Set
`model` under a peer to select a native model. `args` applies to quick
mode and `agent_args` applies to agent mode. Use `agent_args` for
installation-specific options confirmed by your CLI. Keep workspace
selection in the request's `working_dir`.

## Example agent configuration

Add these keys to the top-level section of the existing
`/path/to/workspace/octomesh.toml`, before `[roles]`.

```toml
agent_timeout_secs = 5400
queue_timeout_secs = 1800
failover_when_busy = false
deny_paths = ["/path/to/protected-worktree"]
# Optional, when a systemd user manager is available
# agent_memory_max = "8G"
```

Add these keys within the existing `[peers.codex]` section.

```toml
model = "gpt-6.2-sol"
max_concurrent = 2
# Optional per-peer override
# agent_timeout_secs = 3600
```

Keep the existing runner entry point, roles, and quick `timeout_secs`
values. Agent timeouts apply per attempt and include a short supervisor
grace period for returning the adapter response. A role can take longer
than one attempt when it fails over. Supplying `agent_memory_max` enables
`systemd-run --user --scope -p MemoryMax=…` for agent attempts.
