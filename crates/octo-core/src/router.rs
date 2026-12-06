use crate::config::MeshConfig;
use crate::db::{
    Admission, Blackboard, BusyInfo, CapacitySource, CooldownInfo, DbError, PeerHealth, PeerLease,
    SlotRequest, TaskHistoryRow,
};
use crate::protocol::{AdapterErrorCode, AdapterRequest, AdapterResponse, RequestMode};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::ffi::OsString;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Mutex;
use std::time::{Duration, Instant};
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

    /// Rejected per-request option (`model` or `queue_timeout_secs`). Kept
    /// apart from [`MeshError::InvalidRequest`] for its message; the CLI error
    /// contract classifies both as `invalid_request` (exit 2).
    #[error("Invalid request option: {0}")]
    InvalidOption(String),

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

/// Mask a submitted model override in adapter diagnostics. A credential
/// pasted as a model name is a valid model name, and vendor errors can echo
/// it back, so it must not reach task history, peer health or job results.
fn redact_model(text: String, model: Option<&str>) -> String {
    match model {
        Some(model) if !model.is_empty() => text.replace(model, "***"),
        _ => text,
    }
}

/// Longest cooldown taken from a reset hint in a rate-limit message.
const MAX_RESET_HINT_SECS: u64 = 7 * 24 * 3600;

/// Parse a quota reset hint such as `Resets in 4m59s` or `retry after 2h`.
///
/// Matching is case-insensitive. The duration is a sequence of `<N>d`, `<N>h`,
/// `<N>m` and `<N>s` parts; a bare number counts as seconds.
pub fn parse_reset_hint(text: &str) -> Option<u64> {
    let lower = text.to_ascii_lowercase();
    [
        "resets in",
        "reset in",
        "retry after",
        "retry-after:",
        "retry-after",
    ]
    .iter()
    .filter_map(|marker| {
        let start = lower.find(marker)? + marker.len();
        parse_duration_parts(&lower[start..])
    })
    .next()
}

fn parse_duration_parts(text: &str) -> Option<u64> {
    let bytes = text.as_bytes();
    let mut index = 0;
    let mut total: u64 = 0;
    let mut parts = 0;
    loop {
        while bytes.get(index).is_some_and(u8::is_ascii_whitespace) {
            index += 1;
        }
        let digits = index;
        while bytes.get(index).is_some_and(u8::is_ascii_digit) {
            index += 1;
        }
        if digits == index {
            break;
        }
        let value: u64 = text[digits..index].parse().ok()?;
        let unit = match bytes.get(index) {
            Some(b'd') => 86_400,
            Some(b'h') => 3_600,
            Some(b'm') if bytes.get(index + 1) != Some(&b's') => 60,
            Some(b's') => 1,
            // A bare number is seconds, as in an HTTP Retry-After header.
            next if parts == 0 && !next.is_some_and(u8::is_ascii_alphabetic) => {
                return Some(value);
            }
            _ => break,
        };
        index += 1;
        total = total.saturating_add(value.saturating_mul(unit));
        parts += 1;
    }
    (parts > 0).then_some(total)
}

/// Cooldown for a rate-limited peer: the configured cooldown, extended to a
/// parsed reset hint (capped at seven days).
fn rate_limit_cooldown(configured: u64, error: &str) -> u64 {
    parse_reset_hint(error).map_or(configured, |hint| {
        configured.max(hint.min(MAX_RESET_HINT_SECS))
    })
}

fn busy_detail(info: &BusyInfo) -> String {
    format!(
        "Peer busy (slots {}/{}, queued {})",
        info.slots_in_use, info.capacity, info.queued
    )
}

/// Attempt detail for a peer skipped because of its health state.
///
/// Only the typed health state is named. The peer's stored error comes from
/// another job and may hold that job's paths, prompt text or credentials.
fn cooldown_detail(info: &CooldownInfo) -> String {
    let health = info.health.as_str();
    let subject = if info.model_only {
        "Model override"
    } else {
        "Peer"
    };
    info.until.map_or_else(
        || format!("{subject} unavailable until reset ({health})"),
        |until| {
            format!(
                "{subject} on cooldown until {} ({health})",
                until.to_rfc3339()
            )
        },
    )
}

/// SQLite reports lock contention between processes; the claim can be retried.
fn is_contention(err: &DbError) -> bool {
    matches!(
        err,
        DbError::Sqlite(err) if matches!(
            err.sqlite_error_code(),
            Some(rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked)
        )
    )
}

/// Sleep for `base` with +/-25 % jitter so queued workers do not poll in step.
fn jittered(base: Duration) -> Duration {
    let spread = (Uuid::new_v4().as_u128() % 501) as u64;
    base * (750 + spread as u32) / 1000
}

/// Sleep for `duration`, returning early with `Cancelled` if the job is cancelled.
async fn sleep_unless_cancelled(
    run: Option<&AgentRun<'_>>,
    duration: Duration,
) -> Result<(), MeshError> {
    let Some(run) = run else {
        tokio::time::sleep(duration).await;
        return Ok(());
    };
    tokio::select! {
        biased;
        _ = run.wait_for_cancel() => Err(MeshError::Cancelled),
        _ = tokio::time::sleep(duration) => Ok(()),
    }
}

const POLL_MIN: Duration = Duration::from_millis(100);
const POLL_MAX: Duration = Duration::from_secs(1);
/// Longest wait for another process's SQLite write lock in one claim.
const CLAIM_LOCK_WAIT: Duration = Duration::from_millis(250);
/// Total time a single (non-queued) claim retries SQLite lock contention.
const IMMEDIATE_CLAIM_BUDGET: Duration = Duration::from_secs(5);
/// Consecutive agent-mode timeouts on a peer that start its cooldown.
const AGENT_TIMEOUT_STRIKES: u32 = 3;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerAttempt {
    pub peer: String,
    pub skipped_cooldown: bool,
    pub status: Option<AdapterErrorCode>,
    pub detail: String,
    /// End of the cooldown that made the router skip this peer (RFC 3339).
    #[serde(default)]
    pub cooldown_until: Option<String>,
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
    /// Model for this request only; overrides the peer's configured model.
    #[serde(default)]
    pub model: Option<String>,
    /// Queue wait for this request only; overrides `queue_timeout_secs`.
    #[serde(default)]
    pub queue_timeout_secs: Option<u64>,
}

/// Upper bound for a per-request queue timeout (one day).
pub const MAX_REQUEST_QUEUE_TIMEOUT_SECS: u64 = 86_400;

/// Adapters whose vendor CLI accepts a model selection.
const MODEL_ADAPTERS: [&str; 5] = ["claude", "codex", "agy", "vibe", "mock"];

/// True when configured native args already select a model, so an override
/// would put a second model flag on the vendor command line.
fn args_select_model(adapter: &str, args: &[String]) -> bool {
    args.iter().any(|arg| {
        arg == "--model"
            || arg.starts_with("--model=")
            || (adapter == "codex" && arg.starts_with("-m") && !arg.starts_with("--"))
    })
}

/// A model name becomes one argv element of the vendor CLI, so it must not
/// start with '-' and may only use a conservative character set.
fn valid_model_name(model: &str) -> bool {
    let mut chars = model.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphanumeric())
        && model.len() <= 128
        && chars.all(|c| c.is_ascii_alphanumeric() || "._:/@-".contains(c))
}

impl RouteRequest {
    pub fn effective_mode(&self) -> RequestMode {
        if self.readonly {
            RequestMode::Quick
        } else {
            self.mode
        }
    }

    /// The queue budget for this job: the validated per-request value, or
    /// the configured `queue_timeout_secs` unchanged.
    pub fn queue_timeout(&self, config: &MeshConfig) -> u64 {
        self.queue_timeout_secs.unwrap_or(config.queue_timeout_secs)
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

pub struct MeshRouter {
    config: MeshConfig,
    board: Blackboard,
    working_dir: PathBuf,
    min_depth: u32,
    ancestors: Vec<String>,
    /// Environment for nested callbacks, kept as native strings: a selected
    /// config or blackboard path may hold bytes that are not UTF-8. UTF-8
    /// values are copied into the adapter request's `env`; non-UTF-8 values
    /// are left out of it and reach the spawned runner only through its
    /// process environment.
    callback_env: HashMap<String, OsString>,
    live: Mutex<LiveCaps>,
}

/// Capacities re-read from the config file while the router runs.
#[derive(Default)]
struct LiveCaps {
    /// Config file content the capacities were parsed from.
    content: Option<Vec<u8>>,
    caps: HashMap<String, u32>,
    warned: bool,
}

/// Identity of what the config path resolves to: the file, its size, and
/// its modification and change times. A retargeted symlink, a replaced file
/// or an in-place write changes it even when the size and the modification
/// time are restored, because the inode or the change time differs.
#[derive(Clone, Debug, PartialEq, Eq)]
struct FileStamp {
    #[cfg(unix)]
    id: (u64, u64, i64, i64, i64, i64),
    len: u64,
    modified: Option<std::time::SystemTime>,
}

impl FileStamp {
    fn of(meta: &std::fs::Metadata) -> Self {
        #[cfg(unix)]
        use std::os::unix::fs::MetadataExt;
        Self {
            #[cfg(unix)]
            id: (
                meta.dev(),
                meta.ino(),
                meta.mtime(),
                meta.mtime_nsec(),
                meta.ctime(),
                meta.ctime_nsec(),
            ),
            len: meta.len(),
            modified: meta.modified().ok(),
        }
    }

    /// Stamp of what `path` resolves to now. This only stats the path, so it
    /// does not block on a FIFO or another special file.
    fn of_path(path: &Path) -> Option<Self> {
        std::fs::metadata(path).ok().map(|meta| Self::of(&meta))
    }
}

/// Read the config file without blocking on a FIFO or another special file,
/// which counts as a read failure. Returns the stamp of the opened file even
/// when reading it fails.
fn read_config_file(path: &Path) -> (Option<FileStamp>, std::io::Result<Vec<u8>>) {
    use std::io::Read;
    let mut options = std::fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK);
    }
    let mut file = match options.open(path) {
        Ok(file) => file,
        Err(err) => return (FileStamp::of_path(path), Err(err)),
    };
    let meta = match file.metadata() {
        Ok(meta) => meta,
        Err(err) => return (None, Err(err)),
    };
    let stamp = Some(FileStamp::of(&meta));
    if !meta.is_file() {
        let err = std::io::Error::new(std::io::ErrorKind::InvalidInput, "not a regular file");
        return (stamp, Err(err));
    }
    let mut content = Vec::with_capacity(usize::try_from(meta.len()).unwrap_or(0));
    let read = file.read_to_end(&mut content).map(|_| content);
    (stamp, read)
}

/// A peer's live `max_concurrent` for one claim. The config is read before
/// the claim takes the DB connection; inside the write transaction the claim
/// only stats the config path and retries when it changed.
struct LiveCapacity<'r> {
    router: &'r MeshRouter,
    peer: &'r str,
    stamp: std::cell::RefCell<Option<FileStamp>>,
}

impl CapacitySource for LiveCapacity<'_> {
    fn load(&self) -> u32 {
        let (capacity, stamp) = self.router.load_capacity(self.peer);
        *self.stamp.borrow_mut() = stamp;
        capacity
    }

    fn changed_since_load(&self) -> bool {
        self.router
            .config
            .source_path
            .as_deref()
            .is_some_and(|path| FileStamp::of_path(path) != *self.stamp.borrow())
    }
}

pub struct AgentRun<'a> {
    pub job_id: &'a str,
    pub directory: &'a Path,
    pub set_running: &'a mut (dyn FnMut(bool) -> Result<(), MeshError> + Send + Sync),
    /// Monotonic start of the job's queue budget, set by the worker before it
    /// opens the database. Worker startup is charged to the budget once, and
    /// every candidate peer shares what is left.
    pub queue_started: Option<Instant>,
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
        self.log_entry(peer, event, None);
    }

    /// Callers pass router-generated event text only, so neither the job log
    /// nor a write-failure diagnostic can carry request data such as a model
    /// name; a model override is recorded only as a flag.
    fn log_entry(&self, peer: &str, event: &str, model_override: Option<bool>) {
        let result = (|| -> std::io::Result<()> {
            let mut log = std::fs::OpenOptions::new()
                .append(true)
                .open(self.directory.join("events.jsonl"))?;
            let mut entry =
                serde_json::json!({"time": chrono::Utc::now(), "peer": peer, "event": event});
            if let Some(selected) = model_override {
                entry["model_override"] = selected.into();
            }
            // One O_APPEND write per line: `writeln!` on an unbuffered file
            // issues a write per formatter fragment, so a concurrent reader
            // (`job` polling, tests) could see a partial JSON line.
            log.write_all(format!("{entry}\n").as_bytes())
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
            live: Mutex::default(),
        }
    }

    /// Current `max_concurrent` for `peer`.
    ///
    /// The config file is read on every call through its configured path,
    /// so a retargeted symlink or a replaced file is seen even when the size
    /// and modification time match. It is parsed again only when its content
    /// changes. Raising a limit admits queued jobs at once; lowering it stops
    /// further admissions. If the file cannot be read or parsed, or the path
    /// resolves to something other than a regular file, the last good value
    /// is kept.
    pub fn capacity(&self, peer: &str) -> u32 {
        self.load_capacity(peer).0
    }

    /// The capacity source admission claims use.
    fn live_capacity<'r>(&'r self, peer: &'r str) -> LiveCapacity<'r> {
        LiveCapacity {
            router: self,
            peer,
            stamp: std::cell::RefCell::new(None),
        }
    }

    /// Current `max_concurrent` for `peer` and the stamp of the config file
    /// it was read from.
    fn load_capacity(&self, peer: &str) -> (u32, Option<FileStamp>) {
        let fallback = self.config.max_concurrent_for_peer(peer);
        let Some(path) = &self.config.source_path else {
            return (fallback, None);
        };
        // Read without holding the cache lock, so a slow read delays only
        // this caller.
        let (stamp, read) = read_config_file(path);
        let Ok(mut live) = self.live.lock() else {
            return (fallback, stamp);
        };
        match read {
            Ok(content) => {
                if live.content.as_deref() != Some(content.as_slice()) {
                    let parsed = std::str::from_utf8(&content).ok().map(MeshConfig::parse);
                    live.content = Some(content);
                    match parsed {
                        Some(Ok(fresh)) => {
                            live.caps = fresh
                                .peers
                                .keys()
                                .map(|name| (name.clone(), fresh.max_concurrent_for_peer(name)))
                                .collect();
                            live.warned = false;
                        }
                        // Parse errors can quote the config, so they are not logged.
                        _ if !live.warned => {
                            live.warned = true;
                            warn!("Could not reload config for max_concurrent; keeping last value");
                        }
                        _ => {}
                    }
                }
            }
            Err(err) if !live.warned => {
                live.warned = true;
                warn!(kind = ?err.kind(), "Could not read config for max_concurrent; keeping last value");
            }
            Err(_) => {}
        }
        (live.caps.get(peer).copied().unwrap_or(fallback), stamp)
    }

    pub fn with_callback_env(mut self, env: HashMap<String, OsString>) -> Self {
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

    fn candidates(&self, req: &RouteRequest) -> Result<Vec<String>, MeshError> {
        let effective_depth = req.depth.max(self.min_depth);
        if effective_depth > self.config.max_depth {
            return Err(MeshError::MaxDepthExceeded {
                depth: effective_depth,
                max_depth: self.config.max_depth,
            });
        }

        if !req.caller.is_empty() && req.caller == req.target {
            return Err(MeshError::SelfInvocation {
                caller: req.caller.clone(),
            });
        }
        if self.ancestors.iter().any(|a| a == &req.target) {
            return Err(MeshError::SelfInvocation {
                caller: req.target.clone(),
            });
        }

        self.config
            .resolve_candidates(&req.target)
            .ok_or_else(|| MeshError::UnknownTarget(req.target.clone()))
    }

    pub fn validate_request(&self, req: &RouteRequest) -> Result<PathBuf, MeshError> {
        let candidates = self.candidates(req)?;
        if let Some(secs) = req.queue_timeout_secs {
            if !(1..=MAX_REQUEST_QUEUE_TIMEOUT_SECS).contains(&secs) {
                return Err(MeshError::InvalidOption(format!(
                    "queue_timeout_secs must be between 1 and {MAX_REQUEST_QUEUE_TIMEOUT_SECS}"
                )));
            }
        }
        if let Some(model) = &req.model {
            if !valid_model_name(model) {
                return Err(MeshError::InvalidOption(
                    "model must match ^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$".into(),
                ));
            }
            // Model names are not portable across vendor CLIs.
            if candidates.len() != 1 || self.config.roles.contains_key(&req.target) {
                return Err(MeshError::InvalidOption(
                    "model override requires a single-peer target".into(),
                ));
            }
            let peer = &self.config.peers[&candidates[0]];
            if !MODEL_ADAPTERS.contains(&peer.adapter.as_str()) {
                return Err(MeshError::InvalidOption(format!(
                    "adapter '{}' cannot select a model",
                    peer.adapter
                )));
            }
            let args = match req.effective_mode() {
                RequestMode::Agent => &peer.agent_args,
                RequestMode::Quick => &peer.args,
            };
            if args_select_model(&peer.adapter, args) {
                return Err(MeshError::InvalidOption(
                    "model override conflicts with a model flag in the peer's configured args"
                        .into(),
                ));
            }
        }
        if req.effective_mode() == RequestMode::Agent
            && !candidates.iter().any(|peer| {
                peer != &req.caller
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

    /// Claim a slot on `peer`.
    ///
    /// Without `deadline` (quick mode or `failover_when_busy`) this makes a
    /// single claim; an exhausted queue budget never gets here. With a
    /// deadline the agent job waits in the peer's queue until it is admitted
    /// or the deadline passes.
    /// When `wait_cooldown` is set it also waits out a cooldown that ends
    /// before the deadline, including a cooldown of the request's `model`
    /// override.
    async fn admit<'a>(
        &'a self,
        peer: &'a str,
        slot: SlotRequest<'_>,
        run: Option<&mut AgentRun<'_>>,
        deadline: Option<i64>,
        wait_cooldown: bool,
    ) -> Result<Admission<'a>, MeshError> {
        let Some(deadline) = deadline.filter(|_| run.is_some()) else {
            return self.claim_once(peer, slot, run.as_deref()).await;
        };
        let run = run.expect("queued admission has a job");
        let capacity = self.live_capacity(peer);
        let wait = self.board.peer_wait(peer, run.job_id, deadline);
        // The stored deadline is wall-clock time shared with other processes;
        // this process measures its own wait on the monotonic clock.
        let give_up = wait.give_up();
        let mut queued = false;
        let mut delay = POLL_MIN;
        let mut last_rank = None;
        let mut cooldown_logged = None;
        loop {
            if run.cancelled() {
                return Err(MeshError::Cancelled);
            }
            let left = give_up.saturating_duration_since(Instant::now());
            if left.is_zero() {
                run.log(peer, "queue_timeout");
                return Ok(Admission::TimedOut);
            }
            let claim =
                self.board
                    .claim_peer_within(peer, &capacity, slot, Some(&wait), CLAIM_LOCK_WAIT);
            let mut cooldown_left = None;
            match claim {
                Err(err) if is_contention(&err) => {
                    warn!(%peer, job_id = %run.job_id, "State DB busy during claim; retrying");
                }
                Err(err) => return Err(err.into()),
                Ok(Admission::Busy(info)) => {
                    if !queued {
                        (run.set_running)(false)?;
                        run.log(peer, "queued");
                        queued = true;
                    }
                    if last_rank != Some(info.rank) {
                        last_rank = Some(info.rank);
                        delay = POLL_MIN;
                    }
                }
                Ok(Admission::Cooldown(info))
                    if wait_cooldown
                        && info
                            .until
                            .is_some_and(|until| until.timestamp_millis() <= deadline) =>
                {
                    if !queued {
                        (run.set_running)(false)?;
                        queued = true;
                    }
                    if cooldown_logged != info.until {
                        cooldown_logged = info.until;
                        let until = info.until.map(|until| until.to_rfc3339());
                        run.log(
                            peer,
                            &format!("cooldown_wait until={}", until.unwrap_or_default()),
                        );
                    }
                    cooldown_left = info.until.map(|until| {
                        (until - chrono::Utc::now()).to_std().unwrap_or_default()
                            + Duration::from_millis(5)
                    });
                }
                Ok(Admission::TimedOut) => {
                    run.log(peer, "queue_timeout");
                    return Ok(Admission::TimedOut);
                }
                Ok(admission) => return Ok(admission),
            }
            let mut pause = jittered(delay).min(give_up.saturating_duration_since(Instant::now()));
            if let Some(cooldown_left) = cooldown_left {
                pause = pause.min(cooldown_left);
            }
            sleep_unless_cancelled(Some(&*run), pause).await?;
            delay = (delay * 3 / 2).min(POLL_MAX);
        }
    }

    /// A single claim without a queue entry. SQLite lock contention is
    /// retried with short lock waits for at most `IMMEDIATE_CLAIM_BUDGET`;
    /// no lock wait extends past that budget.
    async fn claim_once<'a>(
        &'a self,
        peer: &'a str,
        slot: SlotRequest<'_>,
        run: Option<&AgentRun<'_>>,
    ) -> Result<Admission<'a>, MeshError> {
        let capacity = self.live_capacity(peer);
        let give_up = Instant::now() + IMMEDIATE_CLAIM_BUDGET;
        let mut delay = POLL_MIN;
        loop {
            let lock_wait = CLAIM_LOCK_WAIT.min(give_up.saturating_duration_since(Instant::now()));
            match self
                .board
                .claim_peer_within(peer, &capacity, slot, None, lock_wait)
            {
                Err(err) if is_contention(&err) && Instant::now() < give_up => {
                    warn!(%peer, "State DB busy during claim; retrying");
                }
                result => return Ok(result?),
            }
            if run.is_some_and(AgentRun::cancelled) {
                return Err(MeshError::Cancelled);
            }
            let pause = jittered(delay).min(give_up.saturating_duration_since(Instant::now()));
            sleep_unless_cancelled(run, pause).await?;
            delay = (delay * 2).min(POLL_MAX);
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
        // One queue budget per job, shared by every candidate peer: the
        // request's own queue timeout or the configured one. Worker startup
        // (before the router existed) is charged to it once.
        let queue_budget = Duration::from_secs(req.queue_timeout(&self.config));
        let queues = run.is_some() && !self.config.failover_when_busy;
        let mut queued_for = run
            .as_mut()
            .and_then(|run| run.queue_started.take())
            .map_or(Duration::ZERO, |started| started.elapsed());
        let eligible = |peer: &String| {
            (req.caller.is_empty() || peer != &req.caller)
                && !self.ancestors.contains(peer)
                && !(mode == RequestMode::Agent && self.config.peers[peer].adapter == "dbus")
        };
        let last_eligible = candidates.iter().rposition(eligible);

        for (index, peer_name) in candidates.into_iter().enumerate() {
            if run.as_ref().is_some_and(AgentRun::cancelled) {
                return Err(MeshError::Cancelled);
            }
            // Also prevent self-delegation or ancestor loop when target was a role
            if (!req.caller.is_empty() && peer_name == req.caller)
                || self.ancestors.iter().any(|a| a == &peer_name)
            {
                if let Some(run) = &run {
                    run.log(&peer_name, "skipped_caller_or_ancestor");
                }
                attempts.push(PeerAttempt {
                    peer: peer_name,
                    skipped_cooldown: false,
                    status: None,
                    detail: "Skipped caller/ancestor peer to prevent loop".to_string(),
                    cooldown_until: None,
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
                    cooldown_until: None,
                });
                continue;
            }
            let timeout_secs = self.config.timeout_for(peer_cfg, mode);
            let lease_secs = timeout_secs + 30;
            // A model other than the peer's configured one gets its own cooldown.
            let override_model = req
                .model
                .as_deref()
                .filter(|model| peer_cfg.model.as_deref() != Some(*model));
            let remaining = queue_budget.saturating_sub(queued_for);
            if queues && remaining.is_zero() {
                // Worker startup or earlier candidates used the whole budget.
                // An immediate claim would get a fresh lock budget and could
                // grant a slot after the request's queue timeout.
                if let Some(run) = &run {
                    run.log(&peer_name, "queue_timeout");
                }
                return Err(MeshError::QueueTimeout {
                    peer: peer_name.clone(),
                    seconds: queued_for.as_secs(),
                });
            }
            let deadline = queues.then(|| {
                chrono::Utc::now().timestamp_millis()
                    + i64::try_from(remaining.as_millis()).unwrap_or(i64::MAX / 2)
            });
            let waited_from = Instant::now();
            let admission = self
                .admit(
                    &peer_name,
                    SlotRequest {
                        lease_secs,
                        model: override_model,
                    },
                    run.as_mut(),
                    deadline,
                    last_eligible == Some(index),
                )
                .await;
            if deadline.is_some() {
                queued_for += waited_from.elapsed();
            }
            let lease = match admission? {
                Admission::Granted(lease) => lease,
                Admission::TimedOut => {
                    return Err(MeshError::QueueTimeout {
                        peer: peer_name.clone(),
                        seconds: queued_for.as_secs(),
                    });
                }
                Admission::Busy(info) => {
                    let detail = busy_detail(&info);
                    info!(peer = %peer_name, %detail, "Skipping peer");
                    if let Some(run) = &run {
                        run.log(&peer_name, "skipped_busy_or_cooldown");
                    }
                    attempts.push(PeerAttempt {
                        peer: peer_name.clone(),
                        skipped_cooldown: true,
                        status: None,
                        detail,
                        cooldown_until: None,
                    });
                    continue;
                }
                Admission::Cooldown(info) => {
                    let detail = cooldown_detail(&info);
                    info!(peer = %peer_name, %detail, "Skipping peer");
                    if let Some(run) = &run {
                        run.log(&peer_name, "skipped_busy_or_cooldown");
                    }
                    attempts.push(PeerAttempt {
                        peer: peer_name.clone(),
                        skipped_cooldown: true,
                        status: None,
                        detail,
                        cooldown_until: info.until.map(|until| until.to_rfc3339()),
                    });
                    continue;
                }
            };

            let mut env = peer_cfg.env.clone();
            for (key, value) in &self.callback_env {
                match value.to_str() {
                    Some(text) => {
                        env.insert(key.clone(), text.to_owned());
                    }
                    // Adapters overlay `env` on the runner's environment, so a
                    // lossy copy would replace the native value the runner
                    // inherits from `invoke_adapter`. Leave the key out.
                    None => {
                        env.remove(key);
                    }
                }
            }
            env.insert("OCTOMESH_DEFAULT_CALLER".to_string(), peer_name.clone());
            env.insert("OCTOMESH_DEPTH".to_string(), effective_depth.to_string());
            env.insert(
                "OCTOMESH_READONLY".to_string(),
                u8::from(req.readonly).to_string(),
            );
            let mut chain = self.ancestors.clone();
            if !req.caller.is_empty() && !chain.iter().any(|c| c == &req.caller) {
                chain.push(req.caller.clone());
            }
            if !chain.iter().any(|c| c == &peer_name) {
                chain.push(peer_name.clone());
            }
            env.insert("OCTOMESH_CALLER_CHAIN".to_string(), chain.join(","));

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
                model: req.model.clone().or_else(|| peer_cfg.model.clone()),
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
                    run.log_entry(&peer_name, "started", Some(req.model.is_some()));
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
                        Ok(response) => response.status.event_name(),
                        Err(MeshError::Cancelled) => "cancelled",
                        Err(_) => "subprocess_error",
                    };
                    run.log(&peer_name, event);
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
                            cooldown_until: None,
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
                        let err_msg = redact_model(
                            redact_secrets(
                                &adapter_resp.error_message.clone().unwrap_or_else(|| {
                                    format!("Adapter returned {:?}", adapter_resp.status)
                                }),
                                &secrets,
                            ),
                            req.model.as_deref(),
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
                        if !retryable
                            && mode == RequestMode::Agent
                            && adapter_resp.status == AdapterErrorCode::Timeout
                        {
                            let cooled = lease.finish_agent_timeout(
                                AGENT_TIMEOUT_STRIKES,
                                self.config.cooldown_for_peer(&peer_name),
                                Some(&err_msg),
                            )?;
                            if cooled {
                                warn!(
                                    peer = %peer_name,
                                    strikes = AGENT_TIMEOUT_STRIKES,
                                    "Repeated agent timeouts; peer on cooldown"
                                );
                            }
                        } else if !retryable {
                            let (health, cooldown_secs) = self.failure_health(
                                &peer_name,
                                mode,
                                adapter_resp.status,
                                &err_msg,
                            );
                            match (override_model, health) {
                                // A rate limit on an override model says nothing
                                // about the peer's other models. Auth and
                                // missing-CLI failures stay peer-wide. The error
                                // text is not kept: it can echo the model.
                                (Some(model), PeerHealth::RateLimited) => lease
                                    .finish_model_cooldown(
                                        model,
                                        cooldown_secs.unwrap_or_default(),
                                    )?,
                                _ => lease.finish(health, cooldown_secs, Some(&err_msg))?,
                            }
                        }
                        record("failed", Some(&err_msg))?;
                        attempts.push(PeerAttempt {
                            peer: peer_name.clone(),
                            skipped_cooldown: false,
                            status: Some(adapter_resp.status),
                            detail: err_msg,
                            cooldown_until: None,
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
                        let err_msg = redact_model(
                            redact_secrets(&sub_err.to_string(), &secrets),
                            req.model.as_deref(),
                        );
                        lease.finish(PeerHealth::Ready, None, Some(&err_msg))?;
                        record("subprocess_error", Some(&err_msg))?;
                        attempts.push(PeerAttempt {
                            peer: peer_name.clone(),
                            skipped_cooldown: false,
                            status: Some(AdapterErrorCode::ExecError),
                            detail: err_msg,
                            cooldown_until: None,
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

    /// Health and cooldown recorded after a final adapter failure.
    ///
    /// A slow agent run says nothing about quota, so a single agent-mode
    /// timeout keeps the peer ready; `PeerLease::finish_agent_timeout` cools
    /// the peer down after `AGENT_TIMEOUT_STRIKES` consecutive ones. A rate
    /// limit honours a reset hint in the error.
    fn failure_health(
        &self,
        peer: &str,
        mode: RequestMode,
        status: AdapterErrorCode,
        error: &str,
    ) -> (PeerHealth, Option<u64>) {
        let configured = self.config.cooldown_for_peer(peer);
        match status {
            AdapterErrorCode::Timeout if mode == RequestMode::Agent => (PeerHealth::Ready, None),
            AdapterErrorCode::RateLimited => (
                PeerHealth::RateLimited,
                Some(rate_limit_cooldown(configured, error)),
            ),
            AdapterErrorCode::Timeout => (PeerHealth::RateLimited, Some(configured)),
            AdapterErrorCode::CliNotFound | AdapterErrorCode::AuthError => {
                (PeerHealth::Dead, Some(configured))
            }
            status => (
                PeerHealth::Ready,
                status.triggers_cooldown().then_some(configured),
            ),
        }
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
            // Native values, including the non-UTF-8 ones left out of `req.env`.
            .envs(&self.callback_env)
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

    #[test]
    fn ignores_short_values() {
        let mut env = HashMap::new();
        env.insert("API_KEY".to_string(), "short".to_string());
        assert_eq!(redact_secrets("key=short", &env), "key=short");
    }

    #[test]
    fn parse_reset_hint_reads_quota_reset_durations() {
        assert_eq!(parse_reset_hint("Usage limit. Resets in 4m59s"), Some(299));
        assert_eq!(parse_reset_hint("resets in 92h11m41s."), Some(331_901));
        assert_eq!(
            parse_reset_hint("Retry after 2d 3h"),
            Some(2 * 86_400 + 3 * 3_600)
        );
        assert_eq!(parse_reset_hint("Retry-After: 30"), Some(30));
        assert_eq!(parse_reset_hint("RESETS IN 45s"), Some(45));
        assert_eq!(parse_reset_hint("wait 300ms then retry after 5ms"), None);
        assert_eq!(parse_reset_hint("no hint"), None);
        assert_eq!(parse_reset_hint("resets in soon"), None);
    }

    #[test]
    fn rate_limit_cooldown_extends_to_hint_with_cap() {
        assert_eq!(rate_limit_cooldown(180, "Resets in 4m59s"), 299);
        assert_eq!(rate_limit_cooldown(600, "Resets in 4m59s"), 600);
        assert_eq!(rate_limit_cooldown(180, "quota exhausted"), 180);
        assert_eq!(
            rate_limit_cooldown(180, "Resets in 400h"),
            MAX_RESET_HINT_SECS
        );
    }

    fn router_with_cooldown(cooldown_secs: u64) -> MeshRouter {
        let config: MeshConfig = toml::from_str(&format!(
            "adapter_runner = [\"true\"]\n[peers.peer]\nadapter = \"mock\"\ncooldown_secs = {cooldown_secs}\n"
        ))
        .unwrap();
        MeshRouter::new(config, Blackboard::open_in_memory().unwrap(), ".")
    }

    #[test]
    fn rate_limit_with_reset_hint_sets_cooldown_from_hint() {
        let router = router_with_cooldown(180);
        let error = "quota exhausted. Resets in 4m59s";
        let (health, cooldown) = router.failure_health(
            "peer",
            RequestMode::Agent,
            AdapterErrorCode::RateLimited,
            error,
        );
        let Admission::Granted(lease) = router.board.claim_peer("peer", 1, 60, None).unwrap()
        else {
            panic!("expected lease")
        };
        lease.finish(health, cooldown, Some(error)).unwrap();
        let state = router.board.list_peer_states().unwrap().remove(0);
        let remaining = (state.cooldown_until.unwrap() - chrono::Utc::now()).num_seconds();
        assert!((295..=299).contains(&remaining), "{remaining}");
    }

    #[test]
    fn agent_timeout_keeps_peer_ready_but_quick_timeout_cools_down() {
        let router = router_with_cooldown(60);
        assert_eq!(
            router.failure_health("peer", RequestMode::Agent, AdapterErrorCode::Timeout, "t"),
            (PeerHealth::Ready, None)
        );
        assert_eq!(
            router.failure_health("peer", RequestMode::Quick, AdapterErrorCode::Timeout, "t"),
            (PeerHealth::RateLimited, Some(60))
        );
    }

    #[test]
    fn cooldown_detail_names_the_until_time_and_typed_reason() {
        let until = chrono::Utc::now();
        let detail = cooldown_detail(&CooldownInfo {
            until: Some(until),
            health: PeerHealth::RateLimited,
            model_only: false,
        });
        assert_eq!(
            detail,
            format!(
                "Peer on cooldown until {} (rate_limited)",
                until.to_rfc3339()
            )
        );
        assert_eq!(
            cooldown_detail(&CooldownInfo {
                until: None,
                health: PeerHealth::Dead,
                model_only: false,
            }),
            "Peer unavailable until reset (dead)"
        );
    }

    fn file_router() -> (MeshRouter, PathBuf) {
        let dir = std::env::temp_dir().join(format!("octo-admit-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let config: MeshConfig =
            toml::from_str("adapter_runner = [\"true\"]\n[peers.peer]\nadapter = \"mock\"\n")
                .unwrap();
        let board = Blackboard::open(dir.join("state.db")).unwrap();
        (MeshRouter::new(config, board, "."), dir)
    }

    /// Hold the state DB's write lock from another connection until released.
    fn hold_write_lock(path: &Path) -> (std::sync::mpsc::Sender<()>, std::thread::JoinHandle<()>) {
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let path = path.to_owned();
        let holder = std::thread::spawn(move || {
            let conn = rusqlite::Connection::open(path).unwrap();
            conn.execute_batch("BEGIN IMMEDIATE").unwrap();
            locked_tx.send(()).unwrap();
            let _ = release_rx.recv();
            conn.execute_batch("COMMIT").unwrap();
        });
        locked_rx.recv().unwrap();
        (release_tx, holder)
    }

    fn deadline_in(duration: Duration) -> i64 {
        chrono::Utc::now().timestamp_millis() + duration.as_millis() as i64
    }

    #[tokio::test]
    async fn queued_admission_honours_its_deadline_under_a_held_write_lock() {
        let (router, dir) = file_router();
        let (release, holder) = hold_write_lock(&dir.join("state.db"));
        let job_id = Uuid::new_v4().to_string();
        let mut set_running = |_: bool| Ok::<(), MeshError>(());
        let mut run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: None,
        };
        let start = Instant::now();
        let admission = router
            .admit(
                "peer",
                SlotRequest::lease(60),
                Some(&mut run),
                Some(deadline_in(Duration::from_secs(1))),
                true,
            )
            .await
            .unwrap();
        let elapsed = start.elapsed();
        assert!(matches!(admission, Admission::TimedOut));
        // Budget plus one bounded lock wait each for the last claim and the
        // queue withdrawal; previously each could block for five seconds.
        assert!(elapsed < Duration::from_millis(1800), "{elapsed:?}");
        release.send(()).unwrap();
        holder.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn queued_admission_sees_cancellation_under_a_held_write_lock() {
        let (router, dir) = file_router();
        let (release, holder) = hold_write_lock(&dir.join("state.db"));
        let job_id = Uuid::new_v4().to_string();
        let mut set_running = |_: bool| Ok::<(), MeshError>(());
        let mut run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: None,
        };
        let cancel = dir.join("cancel");
        let canceller = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(300)).await;
            std::fs::write(cancel, b"").unwrap();
        });
        let start = Instant::now();
        let result = router
            .admit(
                "peer",
                SlotRequest::lease(60),
                Some(&mut run),
                Some(deadline_in(Duration::from_secs(30))),
                true,
            )
            .await;
        let elapsed = start.elapsed();
        assert!(matches!(result, Err(MeshError::Cancelled)));
        assert!(elapsed < Duration::from_millis(1500), "{elapsed:?}");
        canceller.await.unwrap();
        release.send(()).unwrap();
        holder.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn cooldown_wait_wakes_at_the_cooldown_end() {
        let (router, dir) = file_router();
        router
            .board
            .set_peer_health("peer", PeerHealth::RateLimited, Some(1), None)
            .unwrap();
        let job_id = Uuid::new_v4().to_string();
        let mut set_running = |_: bool| Ok::<(), MeshError>(());
        let mut run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: None,
        };
        let start = Instant::now();
        let admission = router
            .admit(
                "peer",
                SlotRequest::lease(60),
                Some(&mut run),
                Some(deadline_in(Duration::from_secs(30))),
                true,
            )
            .await
            .unwrap();
        assert!(matches!(admission, Admission::Granted(_)));
        // The backoff would reach 1.25 s by then; the wait is capped at the end.
        assert!(
            start.elapsed() < Duration::from_millis(1400),
            "{:?}",
            start.elapsed()
        );
        drop(admission);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn lease_write_past_the_queue_budget_never_starts_the_adapter() {
        let dir = std::env::temp_dir().join(format!("octo-late-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("events.jsonl"), b"").unwrap();
        let config: MeshConfig = toml::from_str(
            "adapter_runner = [\"true\"]\nqueue_timeout_secs = 1\n[peers.peer]\nadapter = \"mock\"\n",
        )
        .unwrap();
        let board = Blackboard::open(dir.join("state.db")).unwrap();
        crate::db::tests::add_sleep_function(&board);
        // Stall the lease write, after the capacity check, past the budget.
        board
            .test_conn()
            .execute_batch(
                "CREATE TRIGGER slow_lease AFTER INSERT ON peer_leases
                 BEGIN SELECT sleep_ms(1500); END;",
            )
            .unwrap();
        let router = MeshRouter::new(config, board, ".");
        let job_id = Uuid::new_v4().to_string();
        let started = std::sync::atomic::AtomicBool::new(false);
        let mut set_running = |running: bool| {
            if running {
                started.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok::<(), MeshError>(())
        };
        let run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: None,
        };
        let req = RouteRequest {
            target: "peer".into(),
            prompt: "hello".into(),
            caller: String::new(),
            depth: 0,
            include_diff: false,
            readonly: false,
            mode: RequestMode::Agent,
            working_dir: Some(dir.clone()),
            model: None,
            queue_timeout_secs: None,
        };
        let result = router.route_agent(req, run).await;
        assert!(
            matches!(result, Err(MeshError::QueueTimeout { .. })),
            "{result:?}"
        );
        assert!(!started.load(std::sync::atomic::Ordering::SeqCst));
        let events = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
        assert!(!events.contains("\"started\""), "{events}");
        let leases: i64 = router
            .board
            .test_conn()
            .query_row("SELECT count(*) FROM peer_leases", [], |row| row.get(0))
            .unwrap();
        assert_eq!(leases, 0);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn queued_admission_and_withdrawal_are_bounded_while_the_connection_is_held() {
        let (router, dir) = file_router();
        let board = router.board.clone();
        let (locked_tx, locked_rx) = std::sync::mpsc::channel();
        let holder = std::thread::spawn(move || {
            let _conn = board.test_conn();
            locked_tx.send(()).unwrap();
            std::thread::sleep(Duration::from_millis(2500));
        });
        locked_rx.recv().unwrap();
        let job_id = Uuid::new_v4().to_string();
        let mut set_running = |_: bool| Ok::<(), MeshError>(());
        let mut run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: None,
        };
        let start = Instant::now();
        // `admit` returns only after its queue guard has been dropped.
        let admission = router
            .admit(
                "peer",
                SlotRequest::lease(60),
                Some(&mut run),
                Some(deadline_in(Duration::from_millis(300))),
                true,
            )
            .await
            .unwrap();
        let elapsed = start.elapsed();
        assert!(matches!(admission, Admission::TimedOut));
        // The budget plus one bounded withdrawal attempt.
        assert!(elapsed < Duration::from_millis(1000), "{elapsed:?}");
        holder.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn immediate_claim_gives_up_on_lock_contention_within_its_budget() {
        let (router, dir) = file_router();
        let (release, holder) = hold_write_lock(&dir.join("state.db"));
        let start = Instant::now();
        let result = router
            .admit("peer", SlotRequest::lease(60), None, None, false)
            .await;
        let elapsed = start.elapsed();
        assert!(matches!(result, Err(MeshError::Db(_))));
        // No lock wait runs past the budget; previously the last claim could
        // start with the full 250 ms wait after the budget was spent.
        assert!(
            elapsed < IMMEDIATE_CLAIM_BUDGET + Duration::from_millis(200),
            "{elapsed:?}"
        );
        release.send(()).unwrap();
        holder.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn live_capacity_follows_config_file_changes() {
        let dir = std::env::temp_dir().join(format!("octo-live-cap-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("octomesh.toml");
        let write = |cap: &str| {
            std::fs::write(
                &path,
                format!("adapter_runner = [\"true\"]\n[peers.peer]\nadapter = \"mock\"\n{cap}\n"),
            )
            .unwrap();
        };
        write("max_concurrent = 1");
        let config = MeshConfig::load_from_path(&path).unwrap();
        let router = MeshRouter::new(config, Blackboard::open_in_memory().unwrap(), ".");
        assert_eq!(router.capacity("peer"), 1);
        write("max_concurrent = 4");
        assert_eq!(router.capacity("peer"), 4);
        // A broken file keeps the last good value.
        std::fs::write(&path, "not toml [").unwrap();
        assert_eq!(router.capacity("peer"), 4);
        write("max_concurrent = 2");
        assert_eq!(router.capacity("peer"), 2);
        std::fs::remove_dir_all(&dir).unwrap();
    }

    fn capped_config(cap: u32) -> String {
        format!("adapter_runner = [\"true\"]\n[peers.peer]\nadapter = \"mock\"\nmax_concurrent = {cap}\n")
    }

    /// Lowering the capacity through a config swap must stop admissions while
    /// a slot is still occupied.
    fn assert_lowered_capacity_blocks_claims(router: &MeshRouter, lower: impl FnOnce()) {
        let capacity = router.live_capacity("peer");
        let claim = || {
            router
                .board
                .claim_peer_within(
                    "peer",
                    &capacity,
                    SlotRequest::lease(60),
                    None,
                    CLAIM_LOCK_WAIT,
                )
                .unwrap()
        };
        let Admission::Granted(first) = claim() else {
            panic!("expected first lease")
        };
        let Admission::Granted(second) = claim() else {
            panic!("expected second lease")
        };
        lower();
        assert_eq!(router.capacity("peer"), 1);
        drop(first);
        // One slot is still occupied, so the lowered limit of 1 is full.
        assert!(matches!(
            claim(),
            Admission::Busy(BusyInfo {
                slots_in_use: 1,
                capacity: 1,
                ..
            })
        ));
        drop(second);
        assert!(matches!(claim(), Admission::Granted(_)));
    }

    #[cfg(unix)]
    #[test]
    fn live_capacity_follows_a_retargeted_config_symlink() {
        let dir = std::env::temp_dir().join(format!("octo-live-link-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("three.toml"), capped_config(3)).unwrap();
        std::fs::write(dir.join("one.toml"), capped_config(1)).unwrap();
        let link = dir.join("octomesh.toml");
        std::os::unix::fs::symlink(dir.join("three.toml"), &link).unwrap();
        let config = MeshConfig::load_from_path(&link).unwrap();
        assert_eq!(config.source_path.as_deref(), Some(link.as_path()));
        let router = MeshRouter::new(config, Blackboard::open_in_memory().unwrap(), ".");
        assert_eq!(router.capacity("peer"), 3);
        assert_lowered_capacity_blocks_claims(&router, || {
            let staged = dir.join("staged-link");
            std::os::unix::fs::symlink(dir.join("one.toml"), &staged).unwrap();
            std::fs::rename(&staged, &link).unwrap();
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn live_capacity_sees_a_replacement_with_the_same_size_and_mtime() {
        let dir = std::env::temp_dir().join(format!("octo-live-same-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("octomesh.toml");
        std::fs::write(&path, capped_config(3)).unwrap();
        let config = MeshConfig::load_from_path(&path).unwrap();
        let router = MeshRouter::new(config, Blackboard::open_in_memory().unwrap(), ".");
        assert_eq!(router.capacity("peer"), 3);
        assert_lowered_capacity_blocks_claims(&router, || {
            let before = std::fs::metadata(&path).unwrap();
            std::fs::write(&path, capped_config(1)).unwrap();
            std::fs::File::options()
                .write(true)
                .open(&path)
                .unwrap()
                .set_modified(before.modified().unwrap())
                .unwrap();
            let after = std::fs::metadata(&path).unwrap();
            assert_eq!(after.len(), before.len());
            assert_eq!(after.modified().unwrap(), before.modified().unwrap());
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// Replace the file at `path` with `content` in place, keeping its size
    /// and modification time.
    fn rewrite_keeping_size_and_mtime(path: &Path, content: String) {
        let before = std::fs::metadata(path).unwrap();
        std::fs::write(path, content).unwrap();
        std::fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(before.modified().unwrap())
            .unwrap();
        assert_eq!(std::fs::metadata(path).unwrap().len(), before.len());
    }

    /// The claim reads the config before it waits for the write lock and
    /// only stats it inside the transaction; a swap during the wait is still
    /// caught and reloaded outside the transaction.
    #[test]
    fn config_swapped_during_the_lock_wait_is_reloaded_before_admission() {
        let dir = std::env::temp_dir().join(format!("octo-live-wait-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("octomesh.toml");
        std::fs::write(&path, capped_config(3)).unwrap();
        let config = MeshConfig::load_from_path(&path).unwrap();
        let router = MeshRouter::new(config, Blackboard::open(dir.join("state.db")).unwrap(), ".");
        let capacity = router.live_capacity("peer");
        let Admission::Granted(_running) = router
            .board
            .claim_peer_within(
                "peer",
                &capacity,
                SlotRequest::lease(60),
                None,
                CLAIM_LOCK_WAIT,
            )
            .unwrap()
        else {
            panic!("expected lease")
        };
        let (release, holder) = hold_write_lock(&dir.join("state.db"));
        let (busy_tx, busy_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            let claim = scope.spawn(|| {
                crate::db::tests::report_lock_wait(busy_tx);
                let capacity = router.live_capacity("peer");
                let admission = router
                    .board
                    .claim_peer_within(
                        "peer",
                        &capacity,
                        SlotRequest::lease(60),
                        None,
                        Duration::from_secs(5),
                    )
                    .unwrap();
                crate::db::tests::stop_reporting_lock_wait();
                matches!(
                    admission,
                    Admission::Busy(BusyInfo {
                        slots_in_use: 1,
                        capacity: 1,
                        ..
                    })
                )
            });
            assert!(
                busy_rx.recv().unwrap(),
                "the claim did not meet the held write lock"
            );
            rewrite_keeping_size_and_mtime(&path, capped_config(1));
            release.send(()).unwrap();
            assert!(claim.join().unwrap(), "claim used the stale capacity");
        });
        holder.join().unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A config path that turns into a FIFO is a reload failure. Neither the
    /// capacity read nor a claim blocks on it, and the last value is kept.
    #[cfg(unix)]
    #[test]
    fn config_replaced_by_a_fifo_keeps_the_last_capacity_without_blocking() {
        let dir = std::env::temp_dir().join(format!("octo-live-fifo-{}", Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("octomesh.toml");
        std::fs::write(&path, capped_config(2)).unwrap();
        let config = MeshConfig::load_from_path(&path).unwrap();
        let router = MeshRouter::new(config, Blackboard::open(dir.join("state.db")).unwrap(), ".");
        assert_eq!(router.capacity("peer"), 2);
        std::fs::remove_file(&path).unwrap();
        let fifo = std::ffi::CString::new(path.to_str().unwrap()).unwrap();
        // SAFETY: `fifo` is a valid NUL-terminated path.
        assert_eq!(unsafe { libc::mkfifo(fifo.as_ptr(), 0o600) }, 0);
        let (done_tx, done_rx) = std::sync::mpsc::channel();
        std::thread::scope(|scope| {
            scope.spawn(|| {
                let capacity = router.live_capacity("peer");
                let claim = || {
                    router
                        .board
                        .claim_peer_within(
                            "peer",
                            &capacity,
                            SlotRequest::lease(60),
                            None,
                            CLAIM_LOCK_WAIT,
                        )
                        .unwrap()
                };
                let first = claim();
                let second = claim();
                let third = claim();
                let busy_at_two = matches!(third, Admission::Busy(BusyInfo { capacity: 2, .. }));
                let granted = matches!(
                    (&first, &second),
                    (Admission::Granted(_), Admission::Granted(_))
                );
                let _ = done_tx.send((router.capacity("peer"), granted, busy_at_two));
            });
            let Ok(outcome) = done_rx.recv_timeout(Duration::from_secs(5)) else {
                // Unblock the reader stuck on the FIFO and put a regular file
                // in its place for later reads, then fail.
                let writer = std::fs::OpenOptions::new().write(true).open(&path);
                let staged = dir.join("staged.toml");
                std::fs::write(&staged, capped_config(2)).unwrap();
                std::fs::rename(&staged, &path).unwrap();
                drop(writer);
                panic!("reading the config blocked on a FIFO");
            };
            assert_eq!(outcome, (2, true, true));
        });
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[test]
    fn request_json_without_new_fields_still_deserializes() {
        // Shape written by workers before per-request options existed.
        let old = r#"{"target":"peer","prompt":"Run","caller":"human","depth":1,
            "include_diff":false,"readonly":false,"mode":"agent","working_dir":"/work"}"#;
        let req: RouteRequest = serde_json::from_str(old).unwrap();
        assert_eq!(req.model, None);
        assert_eq!(req.queue_timeout_secs, None);
        let config = toml::from_str::<MeshConfig>("").unwrap();
        assert_eq!(req.queue_timeout(&config), config.queue_timeout_secs);
    }

    fn quick_request(target: &str) -> RouteRequest {
        serde_json::from_str(&format!(
            r#"{{"target":"{target}","prompt":"x","caller":"c","depth":0,"include_diff":false,"readonly":false}}"#
        ))
        .unwrap()
    }

    fn router(config: &str) -> MeshRouter {
        let config = toml::from_str::<MeshConfig>(config).unwrap();
        MeshRouter::new(config, Blackboard::open_in_memory().unwrap(), "/")
    }

    #[test]
    fn configured_queue_timeout_is_not_capped() {
        // The global setting accepts values up to u32::MAX; only an explicit
        // per-request value is limited to one day.
        let config = toml::from_str::<MeshConfig>("queue_timeout_secs = 90000").unwrap();
        let mut req = quick_request("p");
        assert_eq!(req.queue_timeout(&config), 90_000);
        req.queue_timeout_secs = Some(30);
        assert_eq!(req.queue_timeout(&config), 30);
    }

    #[test]
    fn out_of_range_queue_timeout_is_rejected() {
        let router = router("[peers.p]\nadapter = \"mock\"\n");
        for secs in [0, MAX_REQUEST_QUEUE_TIMEOUT_SECS + 1, u64::MAX] {
            let mut req = quick_request("p");
            req.queue_timeout_secs = Some(secs);
            let err = router.validate_request(&req).unwrap_err();
            assert!(
                matches!(&err, MeshError::InvalidOption(detail) if detail.contains("queue_timeout_secs")),
                "{secs}: {err}"
            );
        }
        for secs in [1, MAX_REQUEST_QUEUE_TIMEOUT_SECS] {
            let mut req = quick_request("p");
            req.queue_timeout_secs = Some(secs);
            router.validate_request(&req).unwrap();
        }
    }

    #[test]
    fn model_override_needs_a_model_capable_adapter_without_model_args() {
        let router = router(
            r#"
            [peers.window]
            adapter = "dbus"
            [peers.pinned]
            adapter = "claude"
            args = ["--model", "configured"]
            [peers.pinned_eq]
            adapter = "vibe"
            agent_args = ["--model=configured"]
            [peers.codex_pinned]
            adapter = "codex"
            args = ["-mconfigured"]
            [peers.free]
            adapter = "codex"
            args = ["--json"]
            "#,
        );
        let check = |target: &str, agent: bool| {
            let mut req = quick_request(target);
            req.model = Some("override".into());
            if agent {
                req.mode = RequestMode::Agent;
                req.working_dir = Some("/".into());
            }
            router.validate_request(&req)
        };
        let err = check("window", false).unwrap_err().to_string();
        assert!(err.contains("cannot select a model"), "{err}");
        for (target, agent) in [
            ("pinned", false),
            ("pinned_eq", true),
            ("codex_pinned", false),
        ] {
            let err = check(target, agent).unwrap_err().to_string();
            assert!(
                err.contains("conflicts with a model flag"),
                "{target}: {err}"
            );
        }
        // The flag only matters in the mode whose args are used.
        check("pinned_eq", false).unwrap();
        check("free", false).unwrap();
    }

    #[test]
    fn log_write_failure_diagnostic_omits_request_data() {
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct Capture(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Capture {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let capture = Capture::default();
        let writer = capture.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(move || writer.clone())
            .with_ansi(false)
            .finish();
        let missing = std::env::temp_dir().join(format!("octo-missing-{}", Uuid::new_v4()));
        let mut set_running = |_: bool| Ok(());
        let run = AgentRun {
            job_id: "job",
            directory: &missing,
            set_running: &mut set_running,
            queue_started: None,
        };
        tracing::subscriber::with_default(subscriber, || {
            run.log_entry("peer", "started", Some(true));
        });
        let logged = String::from_utf8(capture.0.lock().unwrap().clone()).unwrap();
        assert!(logged.contains("Failed writing job log"), "{logged}");
        assert!(logged.contains("started"), "{logged}");
        assert!(!logged.contains("model="), "{logged}");
    }

    #[test]
    fn model_names_are_validated() {
        for ok in ["test-model-x", "gpt-6.2", "org/model:tag@v1", "a"] {
            assert!(valid_model_name(ok), "{ok}");
        }
        let long = "a".repeat(129);
        for bad in ["", "-x", "a b", "a;b", "é", long.as_str()] {
            assert!(!valid_model_name(bad), "{bad}");
        }
        assert!(valid_model_name(&"a".repeat(128)));
    }

    #[test]
    fn redacts_the_model_override_in_diagnostics() {
        let text = "quota reached for canary-model-1234".to_string();
        assert_eq!(
            redact_model(text.clone(), Some("canary-model-1234")),
            "quota reached for ***"
        );
        assert_eq!(redact_model(text.clone(), None), text);
    }

    #[test]
    fn model_cooldown_detail_names_the_override() {
        let until = chrono::Utc::now();
        let detail = cooldown_detail(&CooldownInfo {
            until: Some(until),
            health: PeerHealth::RateLimited,
            model_only: true,
        });
        assert_eq!(
            detail,
            format!(
                "Model override on cooldown until {} (rate_limited)",
                until.to_rfc3339()
            )
        );
    }

    fn agent_request(dir: &Path, queue_timeout_secs: Option<u64>) -> RouteRequest {
        RouteRequest {
            target: "peer".into(),
            prompt: "hello".into(),
            caller: String::new(),
            depth: 0,
            include_diff: false,
            readonly: false,
            mode: RequestMode::Agent,
            working_dir: Some(dir.to_owned()),
            model: None,
            queue_timeout_secs,
        }
    }

    #[tokio::test]
    async fn worker_startup_is_charged_to_the_request_queue_budget_once() {
        let (router, dir) = file_router();
        std::fs::write(dir.join("events.jsonl"), b"").unwrap();
        // Another job holds the only slot for the whole test.
        let Admission::Granted(_held) = router.board.claim_peer("peer", 1, 60, None).unwrap()
        else {
            panic!("expected lease")
        };
        let job_id = Uuid::new_v4().to_string();
        let mut set_running = |_: bool| Ok::<(), MeshError>(());
        // Startup already used two of the request's three seconds.
        let run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: Instant::now().checked_sub(Duration::from_secs(2)),
        };
        let start = Instant::now();
        let result = router.route_agent(agent_request(&dir, Some(3)), run).await;
        let elapsed = start.elapsed();
        assert!(
            matches!(result, Err(MeshError::QueueTimeout { .. })),
            "{result:?}"
        );
        // Only the remaining second is spent queueing, not the full budget,
        // and not the configured default.
        assert!(elapsed >= Duration::from_millis(700), "{elapsed:?}");
        assert!(elapsed < Duration::from_millis(1900), "{elapsed:?}");
        std::fs::remove_dir_all(&dir).unwrap();
    }

    #[tokio::test]
    async fn exhausted_budget_times_out_instead_of_claiming_an_idle_peer() {
        // Regression: a zero remaining budget fell through to the immediate
        // claim, which has its own lock budget and granted a late slot.
        let (router, dir) = file_router();
        std::fs::write(dir.join("events.jsonl"), b"").unwrap();
        let job_id = Uuid::new_v4().to_string();
        let started = std::sync::atomic::AtomicBool::new(false);
        let mut set_running = |running: bool| {
            if running {
                started.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            Ok::<(), MeshError>(())
        };
        // Startup already used more than the whole one-second budget.
        let run = AgentRun {
            job_id: &job_id,
            directory: &dir,
            set_running: &mut set_running,
            queue_started: Instant::now().checked_sub(Duration::from_secs(2)),
        };
        let result = router.route_agent(agent_request(&dir, Some(1)), run).await;
        assert!(
            matches!(result, Err(MeshError::QueueTimeout { .. })),
            "{result:?}"
        );
        assert!(!started.load(std::sync::atomic::Ordering::SeqCst));
        let leases: i64 = router
            .board
            .test_conn()
            .query_row("SELECT count(*) FROM peer_leases", [], |row| row.get(0))
            .unwrap();
        assert_eq!(leases, 0);
        let events = std::fs::read_to_string(dir.join("events.jsonl")).unwrap();
        assert!(events.contains("queue_timeout"), "{events}");
        std::fs::remove_dir_all(&dir).unwrap();
    }
}
