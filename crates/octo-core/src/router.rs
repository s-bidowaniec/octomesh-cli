use crate::config::MeshConfig;
use crate::db::{Admission, Blackboard, DbError, PeerHealth, PeerLease, TaskHistoryRow};
use crate::protocol::{AdapterErrorCode, AdapterRequest, AdapterResponse, RequestMode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::timeout;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum MeshError {
    #[error("Anti-loop violation: delegation depth {depth} exceeds max_depth {max_depth}")]
    MaxDepthExceeded { depth: u32, max_depth: u32 },

    #[error("Anti-loop violation: peer '{caller}' cannot invoke itself")]
    SelfInvocation { caller: String },

    #[error("Anti-loop violation: peer '{peer}' is already in the delegation chain")]
    AncestorLoop { peer: String },

    #[error("Unknown peer or role target '{0}'")]
    UnknownTarget(String),

    #[error("All candidate peers for target '{target}' are unavailable or failed: {attempts:?}")]
    AllPeersExhausted {
        target: String,
        attempts: Vec<PeerAttempt>,
    },

    #[error("Database error: {0}")]
    Db(#[from] DbError),

    #[error("Adapter subprocess error: {0}")]
    Subprocess(String),

    #[error("Invalid agent request: {0}")]
    InvalidRequest(String),

    #[error("Agent job cancelled")]
    Cancelled,

    #[error("Agent queue timeout waiting for peer '{peer}' after {seconds}s")]
    QueueTimeout { peer: String, seconds: u64 },

    #[error("Adapter timed out after {0}s")]
    AdapterTimeout(u64),
}

/// Mask known environment credentials in adapter output and task history.
fn redact_secrets(text: &str, env: &HashMap<String, String>) -> String {
    let mut values: Vec<&str> = env
        .iter()
        .filter_map(|(key, value)| {
            let key = key.to_ascii_uppercase();
            let sensitive = ["KEY", "TOKEN", "SECRET", "PASSWORD"]
                .iter()
                .any(|marker| key.contains(marker));
            (sensitive && value.len() >= 8).then_some(value.as_str())
        })
        .collect();
    values.sort_unstable_by_key(|value| std::cmp::Reverse(value.len()));
    values
        .into_iter()
        .fold(text.to_owned(), |out, value| out.replace(value, "***"))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerAttempt {
    pub peer: String,
    pub skipped_cooldown: bool,
    pub status: Option<AdapterErrorCode>,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteRequest {
    pub target: String,
    pub prompt: String,
    pub caller: String,
    pub depth: u32,
    pub include_diff: bool,
    pub readonly: bool,
    #[serde(default)]
    pub mode: RequestMode,
    #[serde(default)]
    pub working_dir: Option<PathBuf>,
}

impl RouteRequest {
    pub fn effective_mode(&self) -> RequestMode {
        if self.readonly {
            RequestMode::Quick
        } else {
            self.mode
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RouteResult {
    pub task_id: String,
    pub target: String,
    pub resolved_peer: String,
    pub adapter: String,
    pub output: String,
    pub attempts: Vec<PeerAttempt>,
}

/// Legacy comma-separated caller chain. Lossy for peer names that contain a
/// comma or leading/trailing whitespace; kept for existing sessions and tools.
pub const CALLER_CHAIN_ENV: &str = "OCTOMESH_CALLER_CHAIN";
/// Lossless caller chain, encoded as `{"v":1,"chain":["peer", ...]}`.
pub const CALLER_CHAIN_JSON_ENV: &str = "OCTOMESH_CALLER_CHAIN_JSON";

/// Encode `chain` for [`CALLER_CHAIN_JSON_ENV`].
pub fn encode_caller_chain_json(chain: &[String]) -> String {
    serde_json::json!({ "v": 1, "chain": chain }).to_string()
}

/// Decode the caller chain from the values of [`CALLER_CHAIN_JSON_ENV`] and
/// [`CALLER_CHAIN_ENV`].
///
/// The lossless value wins while it is valid and the legacy value is absent or
/// is exactly its comma join, so it cannot go stale after someone overrides
/// only the legacy variable. Otherwise the legacy value is split on commas.
pub fn decode_caller_chain(json: Option<&str>, legacy: Option<&str>) -> Vec<String> {
    #[derive(Deserialize)]
    struct Encoded {
        v: u32,
        chain: Vec<String>,
    }
    // Keep every element, including the empty name that `[peers.""]` allows.
    let lossless = json
        .and_then(|raw| serde_json::from_str::<Encoded>(raw).ok())
        .filter(|encoded| encoded.v == 1)
        .map(|encoded| encoded.chain);
    match (lossless, legacy) {
        (Some(chain), None) => chain,
        (Some(chain), Some(raw)) if raw == chain.join(",") => chain,
        (_, Some(raw)) => raw
            .split(',')
            .map(str::trim)
            .filter(|peer| !peer.is_empty())
            .map(String::from)
            .collect(),
        (None, None) => Vec::new(),
    }
}

pub struct MeshRouter {
    config: MeshConfig,
    board: Blackboard,
    working_dir: PathBuf,
    min_depth: u32,
    ancestors: Vec<String>,
    callback_env: HashMap<String, String>,
}

pub struct AgentRun<'a> {
    pub job_id: &'a str,
    pub directory: &'a Path,
    pub set_running: &'a mut (dyn FnMut(bool) -> Result<(), MeshError> + Send + Sync),
}

impl AgentRun<'_> {
    fn cancelled(&self) -> bool {
        self.directory.join("cancel").exists()
    }

    async fn wait_for_cancel(&self) {
        while !self.cancelled() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    fn log(&self, peer: &str, event: &str) {
        let result = (|| -> std::io::Result<()> {
            let mut log = std::fs::OpenOptions::new()
                .append(true)
                .open(self.directory.join("events.jsonl"))?;
            writeln!(
                log,
                "{}",
                serde_json::json!({"time": chrono::Utc::now(), "peer": peer, "event": event})
            )
        })();
        if let Err(err) = result {
            warn!(job_id = %self.job_id, %peer, %event, %err, "Failed writing job log");
        }
    }
}

// Resolve existing symlink components even when the tail of a denied path is absent.
fn canonical_deny_path(path: &Path) -> std::io::Result<PathBuf> {
    match path.canonicalize() {
        Ok(path) => Ok(path),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            let (Some(parent), Some(name)) = (path.parent(), path.file_name()) else {
                return Err(err);
            };
            Ok(canonical_deny_path(parent)?.join(name))
        }
        Err(err) => Err(err),
    }
}

impl MeshRouter {
    pub fn new(config: MeshConfig, board: Blackboard, working_dir: impl Into<PathBuf>) -> Self {
        let peer_names: Vec<String> = config.peers.keys().cloned().collect();
        let _ = board.ensure_peers(&peer_names);
        Self {
            config,
            board,
            working_dir: working_dir.into(),
            min_depth: 0,
            ancestors: Vec::new(),
            callback_env: HashMap::new(),
        }
    }

    pub fn with_callback_env(mut self, env: HashMap<String, String>) -> Self {
        self.callback_env = env;
        self
    }

    pub fn with_env_context(mut self, min_depth: u32, ancestors: Vec<String>) -> Self {
        self.min_depth = min_depth;
        self.ancestors = ancestors;
        self
    }

    pub fn config(&self) -> &MeshConfig {
        &self.config
    }

    pub fn blackboard(&self) -> &Blackboard {
        &self.board
    }

    /// The peer identity of `req.caller`, if it has one.
    ///
    /// An empty caller is anonymous unless the config defines `[peers.""]`, in
    /// which case it names that peer like any other caller does.
    fn caller_identity<'r>(&self, req: &'r RouteRequest) -> Option<&'r str> {
        (!req.caller.is_empty() || self.config.peers.contains_key(&req.caller))
            .then_some(req.caller.as_str())
    }

    /// Whether routing `req` to `peer` is a refused self-invocation.
    ///
    /// Quick mode runs in the caller's own session, so it always refuses a
    /// same-named peer. A detached agent-mode job runs in a new process. It may
    /// name the caller's peer directly unless `allow_self_agent = false`. A role
    /// target reaches the caller only with `allow_self_agent = true`, and then
    /// only as the last candidate (see [`Self::candidates`]). Recursion stays
    /// bounded by the caller chain (`ancestors`) and `max_depth`.
    fn is_self(&self, req: &RouteRequest, peer: &str) -> bool {
        if self.caller_identity(req) != Some(peer) {
            return false;
        }
        if req.effective_mode() != RequestMode::Agent {
            return true;
        }
        let direct = peer == req.target && !self.config.roles.contains_key(&req.target);
        if direct {
            self.config.allow_self_agent == Some(false)
        } else {
            self.config.allow_self_agent != Some(true)
        }
    }

    /// The `OCTOMESH_CALLER_CHAIN` a child spawned on `peer` for `req` inherits.
    fn child_chain(&self, req: &RouteRequest, peer: &str) -> Vec<String> {
        let mut chain = self.ancestors.clone();
        if let Some(caller) = self.caller_identity(req) {
            if !chain.iter().any(|c| c == caller) {
                chain.push(caller.to_owned());
            }
        }
        if !chain.iter().any(|c| c == peer) {
            chain.push(peer.to_owned());
        }
        chain
    }

    fn candidates(&self, req: &RouteRequest) -> Result<Vec<String>, MeshError> {
        let effective_depth = req.depth.max(self.min_depth);
        if effective_depth > self.config.max_depth {
            return Err(MeshError::MaxDepthExceeded {
                depth: effective_depth,
                max_depth: self.config.max_depth,
            });
        }

        // A role name is not a peer identity. The empty caller never matched
        // a role name on main, so a role named "" reaches candidate filtering,
        // which skips `[peers.""]` and keeps any other eligible member.
        let empty_role = req.caller.is_empty() && self.config.roles.contains_key(&req.target);
        if !empty_role && self.is_self(req, &req.target) {
            return Err(MeshError::SelfInvocation {
                caller: req.caller.clone(),
            });
        }
        if self.ancestors.iter().any(|a| a == &req.target) {
            return Err(MeshError::AncestorLoop {
                peer: req.target.clone(),
            });
        }

        let mut candidates = self
            .config
            .resolve_candidates(&req.target)
            .ok_or_else(|| MeshError::UnknownTarget(req.target.clone()))?;
        // When a role may fall back to the caller, try every other peer first.
        if candidates.len() > 1
            && self.caller_identity(req).is_some()
            && !self.is_self(req, &req.caller)
        {
            let (others, own): (Vec<_>, Vec<_>) =
                candidates.into_iter().partition(|peer| peer != &req.caller);
            candidates = others.into_iter().chain(own).collect();
        }
        Ok(candidates)
    }

    pub fn validate_request(&self, req: &RouteRequest) -> Result<PathBuf, MeshError> {
        let candidates = self.candidates(req)?;
        if req.effective_mode() == RequestMode::Agent
            && !candidates.iter().any(|peer| {
                !self.is_self(req, peer)
                    && !self.ancestors.contains(peer)
                    && self.config.peers[peer].adapter != "dbus"
            })
        {
            return Err(MeshError::InvalidRequest(
                "no eligible agent peer in target".into(),
            ));
        }
        let Some(dir) = &req.working_dir else {
            if req.effective_mode() == RequestMode::Agent {
                return Err(MeshError::InvalidRequest("working_dir is required".into()));
            }
            return Ok(self.working_dir.clone());
        };
        if dir.as_os_str().is_empty() {
            return Err(MeshError::InvalidRequest("working_dir is empty".into()));
        }
        let requested = self.working_dir.join(dir);
        if self
            .config
            .deny_paths
            .iter()
            .any(|denied| requested.starts_with(denied))
        {
            return Err(MeshError::InvalidRequest("working_dir is denied".into()));
        }
        let dir = requested.canonicalize().map_err(|err| {
            MeshError::InvalidRequest(format!("cannot resolve working_dir: {err}"))
        })?;
        if !dir.is_dir() || dir.to_str().is_none() {
            return Err(MeshError::InvalidRequest(
                "working_dir must be a directory with a UTF-8 path".into(),
            ));
        }
        for denied in &self.config.deny_paths {
            let resolved = canonical_deny_path(denied).map_err(|err| {
                MeshError::InvalidRequest(format!("cannot resolve deny_paths entry: {err}"))
            })?;
            if dir.starts_with(denied) || dir.starts_with(&resolved) {
                return Err(MeshError::InvalidRequest("working_dir is denied".into()));
            }
        }
        Ok(dir)
    }

    pub async fn route(&self, req: RouteRequest) -> Result<RouteResult, MeshError> {
        self.route_inner(req, None).await
    }

    pub async fn route_agent(
        &self,
        req: RouteRequest,
        run: AgentRun<'_>,
    ) -> Result<RouteResult, MeshError> {
        self.route_inner(req, Some(run)).await
    }

    async fn admit<'a>(
        &'a self,
        peer: &'a str,
        lease_secs: u64,
        run: Option<&mut AgentRun<'_>>,
    ) -> Result<Admission<'a>, MeshError> {
        let capacity = self.config.max_concurrent_for_peer(peer);
        let Some(run) = run.filter(|_| !self.config.failover_when_busy) else {
            return Ok(self.board.claim_peer(peer, capacity, lease_secs, None)?);
        };
        let seconds = self.config.queue_timeout_secs;
        let wait = self.board.peer_wait(peer, run.job_id, seconds);
        let mut waiting = false;
        loop {
            if run.cancelled() {
                return Err(MeshError::Cancelled);
            }
            match self
                .board
                .claim_peer(peer, capacity, lease_secs, Some(&wait))?
            {
                Admission::Busy => {
                    if !waiting {
                        (run.set_running)(false)?;
                        run.log(peer, "queued");
                        waiting = true;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Admission::TimedOut => {
                    run.log(peer, "queue_timeout");
                    return Err(MeshError::QueueTimeout {
                        peer: peer.into(),
                        seconds,
                    });
                }
                admission => return Ok(admission),
            }
        }
    }

    async fn route_inner(
        &self,
        req: RouteRequest,
        mut run: Option<AgentRun<'_>>,
    ) -> Result<RouteResult, MeshError> {
        let working_dir = self.validate_request(&req)?;
        let mode = req.effective_mode();
        if (mode == RequestMode::Agent) != run.is_some() {
            return Err(MeshError::InvalidRequest(
                "agent mode requires a job worker".into(),
            ));
        }
        let candidates = self.candidates(&req)?;
        let effective_depth = req.depth.max(self.min_depth);

        let mut attempts = Vec::new();
        let task_id = run
            .as_ref()
            .map_or_else(|| Uuid::new_v4().to_string(), |run| run.job_id.to_owned());

        for (index, peer_name) in candidates.into_iter().enumerate() {
            if run.as_ref().is_some_and(AgentRun::cancelled) {
                return Err(MeshError::Cancelled);
            }
            // Also prevent self-delegation or ancestor loop when target was a role
            if self.is_self(&req, &peer_name) || self.ancestors.iter().any(|a| a == &peer_name) {
                if let Some(run) = &run {
                    run.log(&peer_name, "skipped_caller_or_ancestor");
                }
                attempts.push(PeerAttempt {
                    peer: peer_name,
                    skipped_cooldown: false,
                    status: None,
                    detail: "Skipped caller/ancestor peer to prevent loop".to_string(),
                });
                continue;
            }

            let peer_cfg = &self.config.peers[&peer_name];
            if mode == RequestMode::Agent && peer_cfg.adapter == "dbus" {
                if let Some(run) = &run {
                    run.log(&peer_name, "skipped_dbus");
                }
                attempts.push(PeerAttempt {
                    peer: peer_name,
                    skipped_cooldown: false,
                    status: None,
                    detail: "D-Bus peers support quick mode only".into(),
                });
                continue;
            }
            let timeout_secs = self.config.timeout_for(peer_cfg, mode);
            let lease_secs = timeout_secs + 30;
            let Admission::Granted(lease) =
                self.admit(&peer_name, lease_secs, run.as_mut()).await?
            else {
                info!(peer = %peer_name, "Peer is busy or on cooldown; skipping");
                if let Some(run) = &run {
                    run.log(&peer_name, "skipped_busy_or_cooldown");
                }
                attempts.push(PeerAttempt {
                    peer: peer_name,
                    skipped_cooldown: true,
                    status: None,
                    detail: "Peer busy or on active cooldown".to_string(),
                });
                continue;
            };

            let mut env = peer_cfg.env.clone();
            env.extend(self.callback_env.clone());
            env.insert("OCTOMESH_DEFAULT_CALLER".to_string(), peer_name.clone());
            env.insert("OCTOMESH_DEPTH".to_string(), effective_depth.to_string());
            env.insert(
                "OCTOMESH_READONLY".to_string(),
                u8::from(req.readonly).to_string(),
            );
            let chain = self.child_chain(&req, &peer_name);
            env.insert(CALLER_CHAIN_ENV.to_string(), chain.join(","));
            env.insert(
                CALLER_CHAIN_JSON_ENV.to_string(),
                encode_caller_chain_json(&chain),
            );

            let adapter_req = AdapterRequest {
                peer: peer_name.clone(),
                adapter: peer_cfg.adapter.clone(),
                prompt: req.prompt.clone(),
                caller: req.caller.clone(),
                depth: effective_depth,
                include_diff: req.include_diff,
                readonly: req.readonly,
                mode,
                deny_paths: self
                    .config
                    .deny_paths
                    .iter()
                    .map(|path| path.to_string_lossy().into_owned())
                    .collect(),
                model: peer_cfg.model.clone(),
                timeout_secs,
                command: peer_cfg.command.clone(),
                args: match mode {
                    RequestMode::Agent => peer_cfg.agent_args.clone(),
                    RequestMode::Quick => peer_cfg.args.clone(),
                },
                env,
                working_dir: working_dir.to_string_lossy().to_string(),
            };

            if let Some(run) = &mut run {
                if run.cancelled() {
                    return Err(MeshError::Cancelled);
                }
                (run.set_running)(true)?;
            }
            let mut secrets: HashMap<_, _> = std::env::vars_os()
                .filter_map(|(key, value)| {
                    Some((key.into_string().ok()?, value.into_string().ok()?))
                })
                .collect();
            secrets.extend(adapter_req.env.clone());
            let preview = redact_secrets(&req.prompt, &secrets);
            let record = |status: &str, error_message: Option<&str>| {
                self.board.record_task(&TaskHistoryRow {
                    id: task_id.clone(),
                    caller: req.caller.clone(),
                    target: req.target.clone(),
                    resolved_peer: peer_name.clone(),
                    depth: effective_depth,
                    status: status.into(),
                    prompt_preview: preview.chars().take(160).collect(),
                    error_message: error_message.map(str::to_owned),
                    created_at: chrono::Utc::now(),
                })
            };

            const MAX_RETRIES: usize = 2;
            for retry in 0..=MAX_RETRIES {
                if let Some(run) = &run {
                    run.log(&peer_name, "started");
                }
                let resp = self
                    .invoke_adapter(
                        &adapter_req,
                        run.as_ref(),
                        index * (MAX_RETRIES + 1) + retry,
                    )
                    .await;
                let resp = match resp {
                    Err(err @ MeshError::AdapterTimeout(_)) => Ok(AdapterResponse {
                        status: AdapterErrorCode::Timeout,
                        output: String::new(),
                        error_message: Some(err.to_string()),
                        peer: peer_name.clone(),
                        adapter: peer_cfg.adapter.clone(),
                        duration_ms: 0,
                    }),
                    result => result,
                };
                if let Some(run) = &run {
                    let event = match &resp {
                        Ok(response) => format!("{:?}", response.status),
                        Err(MeshError::Cancelled) => "cancelled".into(),
                        Err(_) => "subprocess_error".into(),
                    };
                    run.log(&peer_name, &event);
                }
                match resp {
                    Ok(adapter_resp) if adapter_resp.status == AdapterErrorCode::Ok => {
                        lease.finish(PeerHealth::Ready, None, None)?;
                        record("ok", None)?;
                        attempts.push(PeerAttempt {
                            peer: peer_name.clone(),
                            skipped_cooldown: false,
                            status: Some(AdapterErrorCode::Ok),
                            detail: "Succeeded".to_string(),
                        });
                        return Ok(RouteResult {
                            task_id,
                            target: req.target,
                            resolved_peer: peer_name.clone(),
                            adapter: peer_cfg.adapter.clone(),
                            output: redact_secrets(&adapter_resp.output, &secrets),
                            attempts,
                        });
                    }
                    Ok(adapter_resp) => {
                        let err_msg = redact_secrets(
                            &adapter_resp.error_message.clone().unwrap_or_else(|| {
                                format!("Adapter returned {:?}", adapter_resp.status)
                            }),
                            &secrets,
                        );
                        warn!(
                            peer = %peer_name,
                            status = ?adapter_resp.status,
                            "Peer failed"
                        );

                        // A D-Bus prompt can already be in the terminal's input buffer.
                        let retryable = adapter_resp.status.is_transient()
                            && peer_cfg.adapter != "dbus"
                            && retry < MAX_RETRIES;
                        if !retryable {
                            let health = match adapter_resp.status {
                                AdapterErrorCode::RateLimited | AdapterErrorCode::Timeout => {
                                    PeerHealth::RateLimited
                                }
                                AdapterErrorCode::CliNotFound | AdapterErrorCode::AuthError => {
                                    PeerHealth::Dead
                                }
                                _ => PeerHealth::Ready,
                            };
                            let cooldown_secs = adapter_resp
                                .status
                                .triggers_cooldown()
                                .then(|| self.config.cooldown_for_peer(&peer_name));
                            lease.finish(health, cooldown_secs, Some(&err_msg))?;
                        }
                        record("failed", Some(&err_msg))?;
                        attempts.push(PeerAttempt {
                            peer: peer_name.clone(),
                            skipped_cooldown: false,
                            status: Some(adapter_resp.status),
                            detail: err_msg,
                        });
                        if retryable
                            && Self::retry_peer(&lease, lease_secs, retry, run.as_ref(), &peer_name)
                                .await?
                        {
                            continue;
                        }
                    }
                    Err(MeshError::Cancelled) => {
                        lease.finish(PeerHealth::Ready, None, None)?;
                        record("cancelled", None)?;
                        return Err(MeshError::Cancelled);
                    }
                    Err(sub_err) => {
                        let err_msg = redact_secrets(&sub_err.to_string(), &secrets);
                        lease.finish(PeerHealth::Ready, None, Some(&err_msg))?;
                        record("subprocess_error", Some(&err_msg))?;
                        attempts.push(PeerAttempt {
                            peer: peer_name.clone(),
                            skipped_cooldown: false,
                            status: Some(AdapterErrorCode::ExecError),
                            detail: err_msg,
                        });
                    }
                }
                break;
            }

            // A window can receive the prompt before the call or reply times out.
            if peer_cfg.adapter == "dbus" {
                break;
            }
        }

        Err(MeshError::AllPeersExhausted {
            target: req.target,
            attempts,
        })
    }

    async fn retry_peer(
        lease: &PeerLease<'_>,
        lease_secs: u64,
        retry: usize,
        run: Option<&AgentRun<'_>>,
        peer: &str,
    ) -> Result<bool, MeshError> {
        let delay = tokio::time::sleep(Duration::from_millis(250 << retry));
        if let Some(run) = run {
            run.log(peer, "retry_backoff");
            tokio::select! {
                biased;
                _ = run.wait_for_cancel() => {
                    run.log(peer, "cancelled");
                    return Err(MeshError::Cancelled);
                }
                _ = delay => {}
            }
        } else {
            delay.await;
        }
        Ok(lease.renew(lease_secs)?)
    }

    async fn invoke_adapter(
        &self,
        req: &AdapterRequest,
        run: Option<&AgentRun<'_>>,
        index: usize,
    ) -> Result<AdapterResponse, MeshError> {
        let scope = run
            .zip(self.config.agent_memory_max.as_ref())
            .map(|(run, memory)| (format!("octomesh-{}-{index}.scope", run.job_id), memory));
        let scoped = scope.is_some();
        let runner = &self.config.adapter_runner;
        let mut cmd = if let Some((unit, memory)) = &scope {
            let mut cmd = Command::new("systemd-run");
            cmd.args([
                "--user",
                "--scope",
                "--quiet",
                "--collect",
                "--unit",
                unit,
                "-p",
            ])
            .arg(format!("MemoryMax={memory}"))
            .arg("--")
            .args(runner);
            cmd
        } else {
            let mut cmd = Command::new(&runner[0]);
            cmd.args(&runner[1..]);
            cmd
        };
        let runner_dir = self.config.adapter_runner_dir.as_deref().map_or_else(
            || self.working_dir.clone(),
            |dir| self.working_dir.join(dir),
        );
        cmd.current_dir(runner_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        cmd.process_group(0);

        let payload = serde_json::to_vec(req)
            .map_err(|e| MeshError::Subprocess(format!("Failed to serialize request: {e}")))?;
        let mut child = cmd
            .envs(&req.env)
            .spawn()
            .map_err(|e| MeshError::Subprocess(format!("Failed to spawn adapter runner: {e}")))?;
        #[cfg(unix)]
        let group = ProcessGroup(child.id().expect("newly spawned child has a PID") as i32);

        let mut stdin = child.stdin.take().expect("piped stdin");
        let mut stdout = child.stdout.take().expect("piped stdout");
        let mut stderr = child.stderr.take().expect("piped stderr");
        let mut output = Vec::new();
        let mut discard_stderr = tokio::io::sink();
        let exchange = async {
            let send = async move {
                let result = stdin.write_all(&payload).await;
                drop(stdin);
                // A failed launch can close stdin before consuming the payload.
                // Keep its exit status for diagnostics.
                match result {
                    Err(err) if err.kind() == std::io::ErrorKind::BrokenPipe => Ok(()),
                    result => result,
                }
            };
            tokio::try_join!(
                send,
                stdout.read_to_end(&mut output),
                tokio::io::copy(&mut stderr, &mut discard_stderr),
            )?;
            // Keep the leader unreaped while a descendant can still hold a
            // pipe open, so a timeout can signal the original process group.
            child.wait().await
        };
        let wait_for_cancel = async {
            match run {
                Some(run) => run.wait_for_cancel().await,
                None => std::future::pending().await,
            }
        };
        let grace_timeout = Duration::from_secs(req.timeout_secs.saturating_add(5));
        let result = tokio::select! {
            biased;
            _ = wait_for_cancel => Err(MeshError::Cancelled),
            result = timeout(grace_timeout, exchange) => match result {
                Ok(result) => result.map_err(|e| MeshError::Subprocess(format!("Adapter I/O failed: {e}"))),
                Err(_) => Err(MeshError::AdapterTimeout(req.timeout_secs)),
            },
        };

        // A vendor can leave shell children behind even after producing a response.
        #[cfg(unix)]
        drop(group);
        let _ = child.kill().await;
        if let Some((unit, _)) = scope {
            let mut stop = Command::new("systemctl");
            stop.args(["--user", "stop", &unit])
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .kill_on_drop(true);
            let _ = timeout(Duration::from_secs(8), stop.status()).await;
        }

        let status = result?;
        let output = String::from_utf8_lossy(&output);
        serde_json::from_str::<AdapterResponse>(output.trim()).map_err(|e| {
            MeshError::Subprocess(format!(
                "Invalid JSON from adapter (exit={:?}, parse error at line {}, column {}{})",
                status.code(),
                e.line(),
                e.column(),
                if scoped {
                    "; check the user systemd scope"
                } else {
                    ""
                },
            ))
        })
    }
}

#[cfg(unix)]
struct ProcessGroup(i32);

#[cfg(unix)]
impl Drop for ProcessGroup {
    fn drop(&mut self) {
        // The negative PID targets the process group created for this invocation.
        unsafe { libc::kill(-self.0, libc::SIGKILL) };
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn redacts_sensitive_env_values() {
        let mut env = HashMap::new();
        env.insert(
            "MISTRAL_API_KEY".to_string(),
            "sk-test-1234567890".to_string(),
        );
        env.insert(
            "MATRIX_ACCESS_TOKEN".to_string(),
            "syt_abcdefgh".to_string(),
        );
        env.insert("PLAIN_NOTE".to_string(), "hello-world".to_string());
        let text = "auth failed for sk-test-1234567890 (token syt_abcdefgh) note=hello-world";
        let out = redact_secrets(text, &env);
        assert!(!out.contains("sk-test-1234567890"));
        assert!(!out.contains("syt_abcdefgh"));
        assert!(
            out.contains("hello-world"),
            "non-sensitive values stay visible"
        );
        assert!(out.contains("***"));
    }

    fn mesh(extra: &str, min_depth: u32, ancestors: &[&str]) -> MeshRouter {
        let config: MeshConfig = toml::from_str(&format!(
            r#"max_depth = 2
adapter_runner = ["true"]
{extra}
[roles]
coder = ["primary", "backup"]
[peers.primary]
adapter = "mock"
[peers.backup]
adapter = "mock"
"#
        ))
        .unwrap();
        config.validate().unwrap();
        MeshRouter::new(
            config,
            Blackboard::open_in_memory().unwrap(),
            env!("CARGO_MANIFEST_DIR"),
        )
        .with_env_context(
            min_depth,
            ancestors.iter().map(|a| (*a).to_owned()).collect(),
        )
    }

    fn request(target: &str, mode: RequestMode) -> RouteRequest {
        RouteRequest {
            target: target.into(),
            prompt: "test".into(),
            caller: "primary".into(),
            depth: 0,
            include_diff: false,
            readonly: false,
            mode,
            working_dir: Some(".".into()),
        }
    }

    #[test]
    fn agent_mode_allows_same_named_caller_without_chain() {
        let router = mesh("", 0, &[]);
        router
            .validate_request(&request("primary", RequestMode::Agent))
            .expect("a detached agent job may target a peer with the caller's name");
    }

    #[test]
    fn agent_mode_still_refuses_ancestor() {
        let router = mesh("", 1, &["primary"]);
        let err = router
            .validate_request(&request("primary", RequestMode::Agent))
            .unwrap_err();
        assert!(
            matches!(&err, MeshError::AncestorLoop { peer } if peer == "primary"),
            "{err:?}"
        );
        assert!(err
            .to_string()
            .contains("peer 'primary' is already in the delegation chain"));
    }

    #[test]
    fn quick_mode_still_refuses_self() {
        let router = mesh("", 0, &[]);
        let err = router
            .validate_request(&request("primary", RequestMode::Quick))
            .unwrap_err();
        assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
        let mut readonly = request("primary", RequestMode::Agent);
        readonly.readonly = true;
        let err = router.validate_request(&readonly).unwrap_err();
        assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
    }

    #[test]
    fn depth_limit_still_applies() {
        let router = mesh("", 3, &[]);
        let err = router
            .validate_request(&request("primary", RequestMode::Agent))
            .unwrap_err();
        assert!(
            matches!(
                err,
                MeshError::MaxDepthExceeded {
                    depth: 3,
                    max_depth: 2
                }
            ),
            "{err:?}"
        );
    }

    #[test]
    fn allow_self_agent_false_restores_old_behaviour() {
        let router = mesh("allow_self_agent = false", 0, &[]);
        assert_eq!(router.config().allow_self_agent, Some(false));
        let err = router
            .validate_request(&request("primary", RequestMode::Agent))
            .unwrap_err();
        assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
        // A role still resolves, but only to peers other than the caller.
        let role = request("coder", RequestMode::Agent);
        router.validate_request(&role).unwrap();
        assert_eq!(router.candidates(&role).unwrap(), ["primary", "backup"]);
        assert!(router.is_self(&role, "primary"));
        let nested = mesh("allow_self_agent = false", 1, &["backup"]);
        assert!(nested.validate_request(&role).is_err());
    }

    #[test]
    fn unset_allow_self_agent_keeps_role_routing_unchanged() {
        let router = mesh("", 0, &[]);
        assert_eq!(router.config().allow_self_agent, None);
        // A direct agent-mode self-call is allowed ...
        assert!(!router.is_self(&request("primary", RequestMode::Agent), "primary"));
        // ... but a role keeps its order and still skips the caller.
        let role = request("coder", RequestMode::Agent);
        router.validate_request(&role).unwrap();
        assert_eq!(router.candidates(&role).unwrap(), ["primary", "backup"]);
        assert!(router.is_self(&role, "primary"));
        // With the only other peer in the chain, the role has no eligible peer.
        let nested = mesh("", 1, &["backup"]);
        let err = nested.validate_request(&role).unwrap_err();
        assert!(matches!(err, MeshError::InvalidRequest(_)), "{err:?}");
    }

    #[test]
    fn allowed_self_role_orders_caller_last() {
        let router = mesh("allow_self_agent = true", 0, &[]);
        let role = request("coder", RequestMode::Agent);
        router.validate_request(&role).unwrap();
        assert!(!router.is_self(&role, "primary"));
        assert_eq!(router.candidates(&role).unwrap(), ["backup", "primary"]);
        // Quick mode still never routes a role to the caller and keeps its order.
        let quick = request("coder", RequestMode::Quick);
        assert_eq!(router.candidates(&quick).unwrap(), ["primary", "backup"]);
        assert!(router.is_self(&quick, "primary"));
        // With the other peer in the chain, the caller is the fallback.
        let nested = mesh("allow_self_agent = true", 1, &["backup"]);
        nested.validate_request(&role).unwrap();
    }

    #[test]
    fn role_named_like_the_caller_is_not_a_direct_self_call() {
        let mut router = mesh("", 0, &[]);
        router
            .config
            .roles
            .insert("primary".into(), vec!["primary".into(), "backup".into()]);
        let err = router
            .validate_request(&request("primary", RequestMode::Agent))
            .unwrap_err();
        assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
    }

    /// An empty caller names `[peers.""]` when that peer exists, at submit
    /// time (`validate_request`) and at worker time (`is_self`, `child_chain`).
    #[test]
    fn empty_caller_matches_the_empty_named_peer() {
        let empty_peer = |policy: &str| {
            let mut router = mesh(policy, 0, &[]);
            router
                .config
                .peers
                .insert(String::new(), router.config.peers["primary"].clone());
            router
                .config
                .roles
                .insert("solo".into(), vec![String::new()]);
            router
        };
        let as_empty = |target: &str, mode| RouteRequest {
            caller: String::new(),
            ..request(target, mode)
        };
        let role = as_empty("solo", RequestMode::Agent);
        for policy in ["", "allow_self_agent = false"] {
            let router = empty_peer(policy);
            assert!(router.is_self(&role, ""), "{policy:?}");
            let err = router.validate_request(&role).unwrap_err();
            assert!(
                matches!(&err, MeshError::InvalidRequest(msg) if msg.contains("no eligible agent peer")),
                "{policy:?}: {err:?}"
            );
            let quick = as_empty("", RequestMode::Quick);
            let err = router.validate_request(&quick).unwrap_err();
            assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
        }
        // The direct agent-mode call follows the same policy as a named caller.
        let direct = as_empty("", RequestMode::Agent);
        empty_peer("").validate_request(&direct).unwrap();
        let err = empty_peer("allow_self_agent = false")
            .validate_request(&direct)
            .unwrap_err();
        assert!(matches!(err, MeshError::SelfInvocation { .. }), "{err:?}");
        // Opted-in self-delegation lets the role fall back to the caller.
        let router = empty_peer("allow_self_agent = true");
        router.validate_request(&role).unwrap();
        assert_eq!(router.child_chain(&role, ""), [""]);

        // Without `[peers.""]` an empty caller stays anonymous.
        let router = mesh("", 0, &[]);
        let role = as_empty("coder", RequestMode::Agent);
        router.validate_request(&role).unwrap();
        assert!(!router.is_self(&role, "primary"));
        assert_eq!(router.child_chain(&role, "primary"), ["primary"]);
    }

    /// A role named "" is a valid role, not the empty caller's identity. With a
    /// backup it is admitted for `--caller ""` under every policy, the empty
    /// peer is skipped or ordered last, and a role of only the caller is still
    /// refused at submit time.
    #[test]
    fn empty_named_role_with_a_backup_admits_the_empty_caller() {
        let router = |policy: &str, members: &[&str]| {
            let mut router = mesh(policy, 0, &[]);
            router
                .config
                .peers
                .insert(String::new(), router.config.peers["primary"].clone());
            router.config.roles.insert(
                String::new(),
                members.iter().map(|m| (*m).to_owned()).collect(),
            );
            router
        };
        let req = |mode| RouteRequest {
            caller: String::new(),
            ..request("", mode)
        };
        for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
            let mesh = router(policy, &["", "backup"]);
            mesh.validate_request(&req(RequestMode::Agent))
                .unwrap_or_else(|err| panic!("{policy:?}: {err:?}"));
            let candidates = mesh.candidates(&req(RequestMode::Agent)).unwrap();
            if policy.ends_with("true") {
                assert_eq!(candidates, ["backup", ""], "{policy:?}");
                assert!(!mesh.is_self(&req(RequestMode::Agent), ""));
            } else {
                assert!(mesh.is_self(&req(RequestMode::Agent), ""), "{policy:?}");
            }
            // Quick mode skips the empty peer and keeps the backup.
            mesh.validate_request(&req(RequestMode::Quick))
                .unwrap_or_else(|err| panic!("{policy:?}: {err:?}"));
            assert!(mesh.is_self(&req(RequestMode::Quick), ""));

            let only = router(policy, &[""]);
            let result = only.validate_request(&req(RequestMode::Agent));
            if policy.ends_with("true") {
                result.unwrap();
            } else {
                let err = result.unwrap_err();
                assert!(
                    matches!(&err, MeshError::InvalidRequest(msg) if msg.contains("no eligible agent peer")),
                    "{policy:?}: {err:?}"
                );
            }
        }
    }

    #[test]
    fn caller_chain_round_trips_names_with_commas_and_spaces() {
        let chain = vec!["primary,worker".to_owned(), " primary ".to_owned()];
        let json = encode_caller_chain_json(&chain);
        let legacy = chain.join(",");
        assert_eq!(decode_caller_chain(Some(&json), Some(&legacy)), chain);
        assert_eq!(decode_caller_chain(Some(&json), None), chain);
        // The legacy value alone stays lossy, as before.
        assert_eq!(
            decode_caller_chain(None, Some(&legacy)),
            ["primary", "worker", "primary"]
        );
        // A legacy override that disagrees with the JSON value wins.
        assert_eq!(decode_caller_chain(Some(&json), Some("human")), ["human"]);
        // Unknown versions and malformed JSON fall back to the legacy value.
        let v2 = r#"{"v":2,"chain":["x"]}"#;
        assert_eq!(decode_caller_chain(Some(v2), Some("a, b")), ["a", "b"]);
        assert_eq!(
            decode_caller_chain(Some("nope"), None),
            Vec::<String>::new()
        );
        assert_eq!(decode_caller_chain(None, None), Vec::<String>::new());
    }

    #[test]
    fn caller_chain_keeps_the_empty_peer_name() {
        // `[peers.""]` is a valid peer, so the lossless form must keep it.
        let chain = vec!["human".to_owned(), String::new()];
        let json = encode_caller_chain_json(&chain);
        let legacy = chain.join(",");
        assert_eq!(decode_caller_chain(Some(&json), Some(&legacy)), chain);
        assert_eq!(decode_caller_chain(Some(&json), None), chain);
        let only_empty = vec![String::new()];
        let json = encode_caller_chain_json(&only_empty);
        assert_eq!(decode_caller_chain(Some(&json), Some("")), only_empty);
        // The legacy value alone still drops it, as before.
        assert_eq!(decode_caller_chain(None, Some(&legacy)), ["human"]);
    }

    #[test]
    fn self_delegated_child_chain_blocks_recursion() {
        // A child spawned for caller=primary, peer=primary inherits this chain and depth.
        let parent = mesh("", 0, &[]);
        let req = request("primary", RequestMode::Agent);
        parent.validate_request(&req).unwrap();
        let chain = parent.child_chain(&req, "primary");
        assert_eq!(chain, ["primary"]);
        let child = mesh("", req.depth + 1, &["primary"]);
        let err = child
            .validate_request(&request("primary", RequestMode::Agent))
            .unwrap_err();
        assert!(matches!(err, MeshError::AncestorLoop { .. }), "{err:?}");
        // The child may still delegate to a different peer, within max_depth.
        child
            .validate_request(&request("backup", RequestMode::Agent))
            .unwrap();
        let grandchild = mesh("", 3, &["primary", "backup"]);
        assert!(matches!(
            grandchild
                .validate_request(&request("backup", RequestMode::Agent))
                .unwrap_err(),
            MeshError::MaxDepthExceeded { .. } | MeshError::AncestorLoop { .. }
        ));
    }

    #[test]
    fn ignores_short_values() {
        let mut env = HashMap::new();
        env.insert("API_KEY".to_string(), "short".to_string());
        assert_eq!(redact_secrets("key=short", &env), "key=short");
    }
}
