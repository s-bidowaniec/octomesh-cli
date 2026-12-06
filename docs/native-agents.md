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
native CLI there. The adapter runner has its own directory, which defaults
to the mesh's startup directory. Set `adapter_runner_dir` if the adapter
installation is somewhere else.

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

Agent workers join a persistent FIFO queue on the first eligible peer
in the order they reach that peer's queue.
Admission and lease acquisition are atomic across processes. Quick requests
try the next peer if capacity is reserved by running or queued work.
Set `failover_when_busy = true` to let agent requests also try later peers
immediately. Caller exclusions and active cooldowns still apply.

`queue_timeout_secs` defaults to 300 and bounds each wait for a peer.
Jobs start `queued`, become `running` on admission, and finish as
`succeeded`, `failed`, `cancelled`, or `interrupted`. A later peer
attempt may put a job back in `queued`. A queue timeout fails the job.
Cancelling a queued job withdraws its queue entry without starting an
attempt. Admission removes expired entries and skips queue heads whose
worker lock has been released, preserving FIFO order for live jobs.
`octo status` and `mesh_status` show each peer's occupied slots,
configured capacity, and current queue length.

## State DB upgrade

The first open with the new binary automatically migrates the SQLite
schema to version 2. Existing cooldowns and history are preserved.
Active legacy reservations count as occupied slots until their original
deadline. Drain old workers and restart long-lived MCP servers before
switching binaries so all processes sharing the DB use the same lease
tables. Back up the DB before upgrading. Restore that backup for a rollback.

Self-delegation does not change role routing on upgrade. Take a role that
lists the caller's own peer first, with one slot that the caller's session
already holds:

```toml
[roles]
coder = ["claude", "codex"]
```

`octo ask coder --mode agent` from a Claude session still goes straight to
`codex`, whether `allow_self_agent` is unset, `true`, or `false`. Unset and
`false` skip the caller for roles. `true` moves it to the end of the role,
so it serves the job only when `codex` is on cooldown, failed, or already
in the caller chain. See the anti-loop rules below.

One case changes for an empty caller. With `[peers.""]` configured,
`--caller ""` now names that peer, so quick mode skips it in every role,
whatever `allow_self_agent` says. A quick-mode role whose only member is
`""` now fails with "All candidate peers … are unavailable" for
`--caller ""`. Before the upgrade it ran the empty peer.

Agent mode changes for the same caller, and the selected peer can change.
Take `[peers.""]`, a peer `backup`, and a role that lists `""` before
`backup`, such as `"" = ["", "backup"]` or `coder = ["", "backup"]`.
Before the upgrade, `octo ask <role> --mode agent --caller ""` ran the
empty peer. Now unset and `false` skip `[peers.""]` for that caller, so
`backup` serves the job. `true` moves `""` to the end of the role, so it
serves the job only when every other member is unavailable. A role whose
only member is `""` is still refused at submit time with "no eligible agent
peer in target", unless `allow_self_agent = true`.

A role whose name matches the caller or a peer in the caller chain is no
longer refused by name, in any mode. The checks apply to each peer the role
resolves to, so the caller's own member and any ancestor member are skipped
and another eligible member serves the job. For example, a child of
`primary` (chain `["human", "primary"]`) may now call a role
`primary = ["backup"]`; before the upgrade it failed with "cannot invoke
itself". A direct peer target in the chain is still refused before any job
exists, and it now reports "already in the delegation chain" in every mode
and under every `allow_self_agent` value, even when it is also the caller.

## Routing and filesystem access

- Agent mode skips D-Bus peers. HTTP 5xx responses (including 504 Gateway
  Timeout) and overload from native CLI adapters retry on the same peer
  up to twice, with 250 ms and 500 ms delays and no cooldown. Execution
  timeouts, auth failures, and rate limits start a peer cooldown and
  proceed to failover. After retries are exhausted or a peer returns
  another error, role routing tries the next eligible peer. Any edits
  from an earlier attempt remain in the working directory when a request
  retries or fails over.
- For nested calls, register `octo mcp-serve` in the vendor's MCP settings
  or have the agent invoke `"$OCTOMESH_BIN" ask …` from its shell. Preserve
  the inherited environment when launching the MCP server or CLI. The
  router propagates the config, state DB, current peer, ancestors, and
  depth even when the child agent uses a different working directory.
  The last entry in the effective caller chain (see below) overrides both
  CLI `--caller` and MCP `caller` when the chain has entries.
  The vendor's native MCP settings and project trust still apply.
- The router passes the caller chain twice. `OCTOMESH_CALLER_CHAIN_JSON`
  holds `{"v":1,"chain":[...]}` and keeps every peer name exactly,
  including commas, surrounding spaces and the empty name.
  `OCTOMESH_CALLER_CHAIN` keeps the older comma-separated form for
  existing sessions and scripts. A callback reads
  the JSON value unless `OCTOMESH_CALLER_CHAIN` is set to something other
  than its comma join, in which case the comma-separated value wins.
  A JSON value that does not match
  [`schemas/caller-chain.v1.schema.json`](../schemas/caller-chain.v1.schema.json)
  (malformed, not an object, another `v`, or with unknown fields) is
  ignored, and the
  comma-separated value is used. Golden vectors live in
  `schemas/examples/caller-chain/v1/` and
  `tests/contract/fixtures/caller-chain-decode.v1.json`.
- Anti-loop rules: a peer in the caller chain is never invoked
  again ("already in the delegation chain"), and the depth never exceeds
  `max_depth`. This check comes first, so a direct target that is both an
  ancestor and the caller always reports the ancestor loop. Quick mode
  refuses a direct target with the caller's own name ("cannot invoke
  itself"). Role targets are never compared by name; their members are.
  `allow_self_agent` controls agent mode:
  - Unset (the default): a job may name the caller's own peer directly,
    because it runs as a separate process. The child's chain then contains
    that name, so a self-delegated job cannot delegate to itself again.
    Role targets keep skipping the caller as before, so an upgrade does
    not change which peer serves an agent-mode role (for the empty caller,
    see "State DB upgrade" above).
  - `true`: as unset, and a role may also fall back to the caller. The
    caller moves to the end of the role, so every other eligible peer is
    tried first. The caller serves the role only when the other peers are
    on cooldown, failed, in the caller chain, or D-Bus peers. A healthy
    but full peer earlier in the role still queues the job, unless
    `failover_when_busy = true` lets it move on.
  - `false`: agent mode refuses the caller's own peer as well, directly
    and through roles.

  An empty caller (`--caller ""`) is anonymous unless the config defines
  `[peers.""]`. Then it names that peer, and the rules above apply to it
  like to any other caller, when the job is submitted and when it runs.
  A role is never the caller's identity, even a role named `""`: such a
  role with another eligible member serves `--caller ""` through that
  member. Quick mode always skips `[peers.""]` in a role for that caller.
- `deny_paths` contains absolute paths. OctoMesh rejects a working
  directory inside a denied path, resolving symlinks before the check.
  It adds the same paths to the prompt as hard rules. Native agent
  processes run with the local user's permissions. Enforcing a deny list
  at filesystem access time requires host-level isolation.
- `readonly: true` forces quick mode and the short timeout. The native
  adapters choose their read-only permissions and omit custom CLI
  arguments for those requests. Callbacks inherit the read-only setting.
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
queue_timeout_secs = 300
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
