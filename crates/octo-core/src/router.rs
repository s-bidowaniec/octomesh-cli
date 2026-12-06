//! Route requests to peers under the anti-loop and failover policy.

use crate::config::MeshConfig;
use crate::db::{Admission, Blackboard, DbError, PeerHealth, PeerLease, TaskHistoryRow};
use crate::protocol::{AdapterErrorCode, AdapterRequest, AdapterResponse, RequestMode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;
use thiserror::Error;
use tracing::{info, warn};
use uuid::Uuid;

mod subprocess;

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

pub use crate::caller_chain::{
    decode_caller_chain, encode_caller_chain_json, CALLER_CHAIN_ENV, CALLER_CHAIN_JSON_ENV,
};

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
        let is_role = self.config.roles.contains_key(&req.target);
        let empty_role = req.caller.is_empty() && is_role;
        if !empty_role && self.is_self(req, &req.target) {
            return Err(MeshError::SelfInvocation {
                caller: req.caller.clone(),
            });
        }
        // A role target is checked per resolved peer below and in `route_inner`,
        // so an ancestor member is skipped and an eligible member still runs.
        if !is_role && self.ancestors.iter().any(|a| a == &req.target) {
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
}

#[cfg(test)]
mod tests;
