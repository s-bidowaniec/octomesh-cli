use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use octo_core::{
    config::ConfigError, Blackboard, MeshConfig, MeshError, MeshRouter, RequestMode, RouteRequest,
    RouteResult,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::{error, info};

mod backup;
mod jobs;
mod workspace;
use jobs::{JobError, Jobs};
use workspace::Workspace;

const DEFAULT_CONFIG_TOML: &str = include_str!("../../../octomesh.toml.example");
const DEFAULT_PROTOCOL_MD: &str = include_str!("../../../templates/PROTOCOL.md");

#[derive(Parser)]
#[command(
    name = "octo",
    version,
    about = "Hybrid P2P & failover mesh bridge for native terminal AI agents"
)]
struct Cli {
    /// Path to octomesh.toml (default order: ./octomesh.toml, $OCTOMESH_CONFIG, nearest
    /// enclosing directory with octomesh.toml, ~/.octomesh or ~/.config/octomesh)
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    /// Path to the SQLite blackboard (default: $OCTOMESH_DB, else .octomesh/state.db in the
    /// workspace of a workspace config, or state.db next to an env or global config)
    #[arg(long, global = true)]
    db: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Scaffold octomesh.toml, .octomesh/PROTOCOL.md, and optionally sync AGENTS.md / CLAUDE.md
    Init {
        /// Append mesh protocol pointer to AGENTS.md and CLAUDE.md if present (or create AGENTS.md)
        #[arg(long)]
        sync_agents: bool,

        /// Overwrite existing octomesh.toml and PROTOCOL.md
        #[arg(long)]
        force: bool,
    },

    /// Display resolved paths, peer health, cooldown timers, roles, and recent handoffs
    Status {
        /// Print the same data as one JSON object
        #[arg(long)]
        json: bool,
    },

    /// Clear cooldown and reset peer health back to ready
    Reset {
        /// Specific peer name to reset (omit to reset all peers)
        peer: Option<String>,
    },

    /// Route a prompt to a peer or role chain with automatic failover
    Ask {
        /// Target peer name (e.g. claude, codex, vibe, agy) or role (e.g. coder, reviewer, fast, demo)
        target: String,

        /// Prompt or task instructions
        prompt: String,

        /// Identity of calling agent (defaults to $OCTOMESH_DEFAULT_CALLER or 'human-cli').
        /// The last entry in $OCTOMESH_CALLER_CHAIN takes precedence when present.
        #[arg(long)]
        caller: Option<String>,

        /// Current delegation depth
        #[arg(long, default_value_t = 0)]
        depth: u32,

        /// Attach current git status and truncated git diff to prompt context
        #[arg(long)]
        include_diff: bool,

        /// Instruct target agent to operate in strict read-only / audit mode (quick mode only)
        #[arg(long)]
        readonly: bool,

        /// Execution mode (default: quick). Agent mode returns a job id for polling.
        #[arg(long, value_parser = ["quick", "agent"])]
        mode: Option<String>,

        /// Explicit working directory for the native agent
        #[arg(long)]
        working_dir: Option<PathBuf>,

        /// Model for this request only (overrides the peer's configured model).
        /// Requires a single-peer target whose adapter can select a model and
        /// whose configured args carry no model flag.
        #[arg(long, allow_hyphen_values = true)]
        model: Option<String>,

        /// Queue budget in seconds (1..=86400) for an agent job; overrides
        /// queue_timeout_secs. One budget covers worker startup (including
        /// SQLite lock waits), every peer queue wait and a short cooldown wait
        /// on the last candidate. With failover_when_busy no peer queue is
        /// joined, but startup lock waits are still bounded by it. Quick mode
        /// ignores it.
        // Parsed after Clap so that malformed values report invalid_request.
        #[arg(
            long = "queue-timeout",
            value_name = "SECS",
            allow_hyphen_values = true
        )]
        queue_timeout: Option<String>,
    },

    /// Poll, fetch or cancel a detached agent job
    Job {
        #[command(subcommand)]
        command: JobCommand,
    },

    #[command(hide = true)]
    RunJob { directory: PathBuf },

    /// Send an async message to a peer, role members, or '*' (broadcast)
    Send {
        /// Recipient: peer name, role (delivered to each member), or '*' (broadcast)
        target: String,

        /// Message body (keep it short and structured)
        message: String,

        /// Author identity (defaults to $OCTOMESH_DEFAULT_CALLER or 'human-cli')
        #[arg(long)]
        author: Option<String>,

        /// Optional reference to a task_id from `ask` / mesh_ask
        #[arg(long)]
        ref_task: Option<String>,
    },

    /// List direct messages and broadcasts for a peer
    Inbox {
        /// Peer identity to read as (defaults to $OCTOMESH_DEFAULT_CALLER or 'human-cli')
        #[arg(long)]
        peer: Option<String>,

        /// Include already-read messages
        #[arg(long)]
        all: bool,

        /// Mark listed messages as read
        #[arg(long)]
        mark_read: bool,
    },

    /// Run a local Model Context Protocol (MCP) JSON-RPC 2.0 server over stdio
    McpServe,

    /// Manage the project's local shared files and cloud export folder
    Workspace {
        #[command(subcommand)]
        command: WorkspaceCommand,
    },
}

#[derive(Subcommand)]
enum JobCommand {
    Status {
        job_id: String,
    },
    Result {
        job_id: String,
    },
    Cancel {
        job_id: String,
    },
    /// Block until the job reaches a terminal state and print its final status.
    /// Exit codes: 0 succeeded, 5 failed/cancelled/interrupted, 124 wait timed out.
    Wait {
        job_id: String,
        /// Give up after this many seconds (0 waits forever)
        #[arg(long, default_value_t = 0)]
        timeout: u64,
        /// Poll interval in milliseconds
        #[arg(long, default_value_t = 1000)]
        interval: u64,
    },
}

#[derive(Subcommand)]
enum WorkspaceCommand {
    /// Create the shared files and exports directories
    Init,
    /// Print the project root and shared directories as JSON
    Info,
    /// Copy a completed file from the shared files directory to exports
    Publish {
        /// Relative path within the shared files directory
        file: PathBuf,
    },
    /// Exchange immutable workspace revisions through an encrypted rclone remote
    Backup(backup::BackupArgs),
}

fn global_config_dirs() -> Vec<PathBuf> {
    let mut dirs = Vec::new();
    if let Some(home) = std::env::var_os("HOME") {
        dirs.push(PathBuf::from(&home).join(".octomesh"));
    }
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME") {
        dirs.push(PathBuf::from(xdg).join("octomesh"));
    } else if let Some(home) = std::env::var_os("HOME") {
        dirs.push(PathBuf::from(home).join(".config").join("octomesh"));
    }
    dirs
}

/// Config and state paths for one invocation, with where each one came from.
#[derive(Clone, Debug)]
struct ResolvedPaths {
    config: PathBuf,
    config_source: &'static str,
    db: PathBuf,
    db_source: &'static str,
    jobs_root: PathBuf,
    warnings: Vec<String>,
}

impl ResolvedPaths {
    /// Directory a relative `adapter_runner_dir` (and the default runner
    /// directory) is resolved against. A config found in the cwd or an
    /// enclosing directory is a workspace config whose runner settings (for
    /// example `uv run --project adapters`) name paths inside that workspace,
    /// so they resolve against the config's directory, wherever in the
    /// workspace the caller runs. Other configs (`--config`,
    /// `$OCTOMESH_CONFIG`, global) keep the invocation directory as before.
    fn runner_base(&self, cwd: &Path) -> PathBuf {
        match self.config_source {
            "cwd" | "ancestor" => self
                .config
                .parent()
                .filter(|dir| !dir.as_os_str().is_empty())
                .map_or_else(|| cwd.to_owned(), |dir| absolute(cwd, dir.to_owned())),
            _ => cwd.to_owned(),
        }
    }

    fn emit_warnings(&self) {
        for warning in &self.warnings {
            eprintln!("octo: warning: {warning}");
        }
    }
}

fn non_empty_env(name: &str) -> Option<PathBuf> {
    std::env::var_os(name)
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
}

fn absolute(cwd: &Path, path: PathBuf) -> PathBuf {
    if path.is_absolute() {
        path
    } else {
        cwd.join(path)
    }
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (a.canonicalize(), b.canonicalize()) {
        (Ok(a), Ok(b)) => a == b,
        _ => a == b,
    }
}

/// Whether `path` can be an implicit config: anything but a directory that
/// exists (following symlinks). A named pipe or process substitution placed
/// at a config location is a config stream: it is selected and consumed by
/// the one load, like before ancestor discovery existed, instead of silently
/// falling through to another (possibly different) mesh's config.
fn config_candidate(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|meta| !meta.is_dir())
}

/// Nearest directory at or above `start` holding an `octomesh.toml`. The walk
/// does not stop at repository boundaries: a workspace may contain many repos.
fn ancestor_config(start: &Path) -> Option<PathBuf> {
    start
        .ancestors()
        .map(|dir| dir.join("octomesh.toml"))
        .find(|candidate| config_candidate(candidate))
}

fn workspace_db(config: &Path) -> PathBuf {
    config
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join(".octomesh")
        .join("state.db")
}

fn sibling_db(config: &Path) -> PathBuf {
    config
        .parent()
        .unwrap_or_else(|| Path::new("."))
        .join("state.db")
}

/// Whether a blackboard store is in use: it holds messages, tasks or
/// handoffs, or its detached job directory has entries.
fn store_in_use(db: &Path) -> bool {
    let jobs_root = Jobs::root_for(&db.canonicalize().unwrap_or_else(|_| db.to_owned()));
    Blackboard::holds_records(db)
        || fs::read_dir(jobs_root).is_ok_and(|mut entries| entries.next().is_some())
}

/// The implicit store a pre-ancestor-discovery binary used for the same
/// invocation, when ancestor discovery would select a different store and the
/// former one is in use. Returns the former config (a global config, or the
/// ancestor config when there was none) and its store.
///
/// Without this an upgrade silently moves an existing caller from a populated
/// blackboard (`~/.octomesh/state.db` next to a global config, or
/// `./.octomesh/state.db`) to an empty workspace store: inbox reads succeed
/// empty and job ids become unknown. The former store is kept until the caller
/// selects a store explicitly or moves the former one away.
///
/// The check is made once per former store: when the former store is unused
/// and the workspace store is chosen, that choice is recorded in the
/// workspace's `.octomesh/` directory under the former store's key. Otherwise
/// the first unrelated write to the former store (for example an `octo send`
/// from outside the workspace) would move this caller off the workspace store
/// and make its running jobs unknown. The choice is scoped to that former
/// store only: another profile (a different global config and DB) using the
/// same directory still gets its own check, so its populated store is kept.
fn legacy_store(
    cwd: &Path,
    ancestor: &Path,
    global_cfg: Option<&Path>,
) -> Option<(PathBuf, &'static str, PathBuf)> {
    let workspace = workspace_db(ancestor);
    let (config, config_source, db) = match global_cfg {
        Some(global) => (global.to_owned(), "global", sibling_db(global)),
        None => (
            ancestor.to_owned(),
            "ancestor",
            cwd.join(".octomesh").join("state.db"),
        ),
    };
    if same_file(&db, &workspace) {
        return None;
    }
    let key = choice_key(&db);
    if workspace_chosen(&workspace, &key) {
        return None;
    }
    if store_in_use(&db) {
        return Some((config, config_source, db));
    }
    record_workspace_choice(&workspace, &key);
    None
}

/// Name of the file in a workspace's `.octomesh/` directory that records the
/// former default stores for which implicit discovery already chose the
/// workspace store. Entries are NUL-terminated.
///
/// Earlier builds also wrote unqualified `dir:` entries for the invocation
/// directory. They are ignored: a directory alone does not say which former
/// store was checked, so it must not hide another profile's populated store.
const STORE_CHOICES: &str = "implicit-store-choices";

/// The stable entry for the former store `db`: its path resolved through
/// symlinks where the directory exists, so the same choice is found from every
/// alias and from every directory that shares this former store.
fn choice_key(db: &Path) -> Vec<u8> {
    let db = match (db.parent(), db.file_name()) {
        (Some(parent), Some(name)) => parent
            .canonicalize()
            .map(|p| p.join(name))
            .unwrap_or_else(|_| db.to_owned()),
        _ => db.to_owned(),
    };
    [b"store:".as_slice(), &choice_path_bytes(&db)].concat()
}

/// The NUL-free byte form of `path` inside a store-choice entry: the raw
/// bytes on Unix (the format existing entries use, and a Unix path cannot
/// contain NUL), and the hexadecimal UTF-16 code units on Windows, which keep
/// unpaired surrogates distinct without relying on an unstable encoding.
#[cfg(unix)]
fn choice_path_bytes(path: &Path) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    path.as_os_str().as_bytes().to_vec()
}

#[cfg(windows)]
fn choice_path_bytes(path: &Path) -> Vec<u8> {
    use std::os::windows::ffi::OsStrExt;
    hex_wide_units(path.as_os_str().encode_wide())
}

#[cfg(not(any(unix, windows)))]
fn choice_path_bytes(path: &Path) -> Vec<u8> {
    hex_wide_units(path.to_string_lossy().encode_utf16())
}

/// Lower-case hexadecimal, four digits per UTF-16 code unit.
#[cfg(any(test, not(unix)))]
fn hex_wide_units(units: impl IntoIterator<Item = u16>) -> Vec<u8> {
    units
        .into_iter()
        .flat_map(|unit| format!("{unit:04x}").into_bytes())
        .collect()
}

/// Whether implicit discovery already chose `workspace_store` for the former
/// store with entry `key`.
fn workspace_chosen(workspace_store: &Path, key: &[u8]) -> bool {
    let Ok(raw) = fs::read(workspace_store.with_file_name(STORE_CHOICES)) else {
        return false;
    };
    raw.split(|b| *b == 0).any(|entry| entry == key)
}

/// Record that implicit discovery chose `workspace_store` for the former store
/// with entry `key`. Best effort: when the workspace directory is not writable
/// the choice is re-evaluated on the next invocation.
fn record_workspace_choice(workspace_store: &Path, key: &[u8]) {
    use std::io::Write as _;
    let Some(dir) = workspace_store.parent() else {
        return;
    };
    if fs::create_dir_all(dir).is_err() {
        return;
    }
    let mut entries = key.to_vec();
    entries.push(0);
    if let Ok(mut file) = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(dir.join(STORE_CHOICES))
    {
        // One short O_APPEND write: concurrent writers do not interleave
        // inside it, and a duplicate entry is harmless.
        let _ = file.write_all(&entries);
    }
}

/// The config for an explicitly selected DB (`--db` or `$OCTOMESH_DB`) when
/// no config is selected explicitly and `ancestor` encloses the cwd.
///
/// Before ancestor discovery such an invocation used the global config, so
/// scripts that pin a store (the former global `state.db`, the workspace's
/// `.octomesh/state.db`, or any other path) were routed by the global roles
/// and peers. Pairing that store with the workspace config instead would
/// submit jobs to a different peer under a valid job id. The ancestor config
/// is therefore used only when no global config exists (an older binary had
/// no config to route with); `--config` opts into different routing. The
/// choice depends neither on the DB path nor on whether the store is
/// populated, so it cannot flip after the first job.
fn explicit_db_config(
    db: &Path,
    ancestor: PathBuf,
    global_cfg: Option<PathBuf>,
    warnings: &mut Vec<String>,
) -> (PathBuf, &'static str) {
    match global_cfg {
        Some(global) => {
            if !same_file(&global, &ancestor) {
                warnings.push(format!(
                    "using the global config {} for the selected state DB {} although {} exists in an enclosing directory; pass --config {} to route by it",
                    global.display(),
                    db.display(),
                    ancestor.display(),
                    ancestor.display()
                ));
            }
            (global, "global")
        }
        None => (ancestor, "ancestor"),
    }
}

/// Resolve the config and blackboard paths.
///
/// Config: `--config` > `./octomesh.toml` (ignored for nested agent callbacks
/// that inherit `$OCTOMESH_CONFIG`) > `$OCTOMESH_CONFIG` > nearest ancestor
/// `octomesh.toml` > global config directories > `./octomesh.toml` (missing).
/// DB: `--db` > `$OCTOMESH_DB` > derived from the config location.
///
/// An ancestor config with an implicit DB yields to the store an older binary
/// used (see `legacy_store`) while that store is in use. An ancestor config
/// with an explicit DB applies only when no global config exists; otherwise the
/// explicit DB keeps the global config an older binary paired it with (see
/// `explicit_db_config`).
fn resolve_paths(config_arg: Option<PathBuf>, db_arg: Option<PathBuf>) -> ResolvedPaths {
    let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
    let local_cfg = cwd.join("octomesh.toml");
    let env_cfg = non_empty_env("OCTOMESH_CONFIG").map(|p| absolute(&cwd, p));
    let db_arg = db_arg.map(|p| absolute(&cwd, p));
    let env_db = non_empty_env("OCTOMESH_DB").map(|p| absolute(&cwd, p));
    let explicit_db = db_arg.clone().or_else(|| env_db.clone());
    let nested = std::env::var_os("OCTOMESH_DEPTH").is_some();
    let global_cfg = global_config_dirs()
        .iter()
        .map(|dir| dir.join("octomesh.toml"))
        .find(|candidate| config_candidate(candidate));
    let mut warnings = Vec::new();
    let mut legacy_db = None;

    let (config, config_source) = if let Some(explicit) = config_arg {
        (absolute(&cwd, explicit), "flag")
    } else if config_candidate(&local_cfg) && !(nested && env_cfg.is_some()) {
        if let Some(env_cfg) = env_cfg.as_deref().filter(|e| !same_file(e, &local_cfg)) {
            warnings.push(format!(
                "./octomesh.toml ({}) overrides $OCTOMESH_CONFIG ({}); pass --config to choose explicitly",
                local_cfg.display(),
                env_cfg.display()
            ));
        }
        (local_cfg, "cwd")
    } else if let Some(env_cfg) = env_cfg {
        if !nested {
            if let Some(found) = ancestor_config(&cwd).filter(|a| !same_file(a, &env_cfg)) {
                warnings.push(format!(
                    "using $OCTOMESH_CONFIG ({}) although {} exists in an enclosing directory",
                    env_cfg.display(),
                    found.display()
                ));
            }
        }
        (env_cfg, "env")
    } else if let Some(found) = ancestor_config(&cwd) {
        if let Some(explicit) = explicit_db.as_deref() {
            explicit_db_config(explicit, found, global_cfg, &mut warnings)
        } else {
            match legacy_store(&cwd, &found, global_cfg.as_deref()) {
                Some((config, source, db)) => {
                    warnings.push(format!(
                        "using the existing state DB {} (config {}) instead of {} for the enclosing workspace config {}; pass --db or set $OCTOMESH_DB to choose, or move the existing DB away to switch",
                        db.display(),
                        config.display(),
                        workspace_db(&found).display(),
                        found.display()
                    ));
                    legacy_db = Some(db);
                    (config, source)
                }
                None => (found, "ancestor"),
            }
        }
    } else if let Some(found) = global_cfg {
        (found, "global")
    } else {
        warnings.push(format!(
            "no octomesh.toml found in {} or its parents, $OCTOMESH_CONFIG or the global config directories; run 'octo init'",
            cwd.display()
        ));
        (local_cfg, "default")
    };

    let (db, db_source) = if let Some(explicit) = db_arg {
        (explicit, "flag")
    } else if let Some(env_db) = env_db {
        (env_db, "env")
    } else if let Some(legacy) = legacy_db {
        (legacy, "legacy")
    } else {
        match config_source {
            "cwd" | "ancestor" => (workspace_db(&config), "workspace"),
            "env" => (sibling_db(&config), "config-dir"),
            "global" => (sibling_db(&config), "global"),
            _ => (cwd.join(".octomesh").join("state.db"), "cwd"),
        }
    };

    let jobs_root = Jobs::root_for(&db.canonicalize().unwrap_or_else(|_| db.clone()));
    ResolvedPaths {
        config,
        config_source,
        db,
        db_source,
        jobs_root,
        warnings,
    }
}

/// A config parse failure reduced to the file and error location. The TOML
/// parser's own message quotes the offending source line and value, which can
/// hold secrets (for example a peer's `env` table), so it is never shown.
#[derive(Debug)]
struct ConfigParseError {
    path: PathBuf,
    location: Option<(usize, usize)>,
}

impl ConfigParseError {
    fn new(path: &Path, raw: &str, span: Option<std::ops::Range<usize>>) -> Self {
        let location = span.and_then(|span| {
            let before = raw.get(..span.start)?;
            let line = before.matches('\n').count() + 1;
            let column = before.rsplit('\n').next().unwrap_or("").chars().count() + 1;
            Some((line, column))
        });
        Self {
            path: path.to_owned(),
            location,
        }
    }
}

impl std::fmt::Display for ConfigParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Failed to parse TOML config {}", self.path.display())?;
        if let Some((line, column)) = self.location {
            write!(f, " at line {line}, column {column}")?;
        }
        write!(f, " (source text omitted)")
    }
}

impl std::error::Error for ConfigParseError {}

/// Parse config bytes without ever surfacing config source text in errors.
fn parse_config(path: &Path, raw: &[u8]) -> Result<MeshConfig> {
    let text = std::str::from_utf8(raw).map_err(|err| ConfigError::Io {
        path: path.to_owned(),
        source: std::io::Error::new(std::io::ErrorKind::InvalidData, err),
    })?;
    MeshConfig::parse(text).map_err(|err| match err {
        ConfigError::Parse(parse) => ConfigParseError::new(path, text, parse.span()).into(),
        other => other.into(),
    })
}

/// A config read once: the parsed config, the exact bytes it was built from
/// and whether they came from a regular file (not a FIFO or other stream).
struct LoadedConfig {
    config: MeshConfig,
    raw: Vec<u8>,
    regular: bool,
}

/// Read the config file once. The type is taken from the opened descriptor,
/// so it describes the very file the bytes came from.
fn read_config(path: &Path) -> Result<LoadedConfig> {
    use std::io::Read as _;
    let io_error = |source| ConfigError::Io {
        path: path.to_owned(),
        source,
    };
    let mut file = fs::File::open(path).map_err(io_error)?;
    let regular = file.metadata().map_err(io_error)?.is_file();
    let mut raw = Vec::new();
    file.read_to_end(&mut raw).map_err(io_error)?;
    Ok(LoadedConfig {
        config: parse_config(path, &raw)?,
        raw,
        regular,
    })
}

/// Load the mesh config without ever surfacing config source text in errors.
pub(crate) fn load_config(path: &Path) -> Result<MeshConfig> {
    Ok(read_config(path)?.config)
}

/// Read the config file again without blocking. Returns `Ok(None)` when the
/// path is not a regular file: a FIFO or another stream was consumed by the
/// first read and cannot be read a second time. The file is opened without
/// blocking and its type is checked on the opened descriptor, so replacing
/// the path between the check and the read cannot reach a blocking read.
fn reread_config_bytes(path: &Path) -> std::io::Result<Option<Vec<u8>>> {
    use std::io::Read;
    let mut options = fs::OpenOptions::new();
    options.read(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.custom_flags(libc::O_NONBLOCK | libc::O_NOCTTY);
    }
    let mut file = options.open(path)?;
    if !file.metadata()?.is_file() {
        return Ok(None);
    }
    let mut raw = Vec::new();
    file.read_to_end(&mut raw)?;
    Ok(Some(raw))
}

/// A path as JSON text. Native paths may hold bytes that are not UTF-8, which
/// serde rejects; machine output must never panic on them.
fn path_text(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}

/// Reject `readonly` combined with an explicitly requested agent mode instead
/// of silently downgrading it to a quick run. Shared by the CLI and MCP.
fn check_readonly_mode(readonly: bool, explicit_agent: bool) -> Result<(), MeshError> {
    if readonly && explicit_agent {
        return Err(MeshError::InvalidRequest(
            "readonly cannot be combined with agent mode; readonly requests run in quick mode"
                .into(),
        ));
    }
    Ok(())
}

fn inherited_readonly() -> bool {
    std::env::var("OCTOMESH_READONLY").as_deref() == Ok("1")
}

const INHERITED_READONLY_WARNING: &str = "readonly forces quick mode (inherited \
     OCTOMESH_READONLY=1); agent mode is ignored and no job id is returned";

/// Stable machine-readable error code and process exit status.
fn classify_error(err: &anyhow::Error) -> (&'static str, i32) {
    for cause in err.chain() {
        if cause.is::<ConfigParseError>() || cause.is::<ConfigError>() {
            return ("invalid_config", 1);
        }
        if let Some(err) = cause.downcast_ref::<MeshError>() {
            return match err {
                MeshError::InvalidRequest(_) | MeshError::InvalidOption(_) => {
                    ("invalid_request", 2)
                }
                MeshError::SelfInvocation { .. } => ("self_invocation", 2),
                MeshError::MaxDepthExceeded { .. } => ("max_depth", 2),
                MeshError::UnknownTarget(_) => ("unknown_target", 2),
                MeshError::AllPeersExhausted { .. } => ("peers_unavailable", 4),
                MeshError::QueueTimeout { .. } => ("queue_timeout", 4),
                _ => ("internal", 1),
            };
        }
        if let Some(err) = cause.downcast_ref::<JobError>() {
            return match err {
                JobError::InvalidId(_) => ("invalid_job_id", 3),
                JobError::Unknown { .. } => ("unknown_job", 3),
            };
        }
    }
    ("internal", 1)
}

/// Find another job store that holds `id`, so a lookup from the wrong
/// directory or with the wrong `--db` can tell the caller where to look.
fn other_store_for(id: &str, current_root: &Path) -> Option<PathBuf> {
    let cwd = std::env::current_dir().ok();
    let mut candidates = Vec::new();
    if let Some(found) = cwd.as_deref().and_then(ancestor_config) {
        candidates.push(workspace_db(&found));
    }
    // Before ancestor discovery every invocation without a cwd config or
    // `$OCTOMESH_DB` stored jobs under ./.octomesh, and `--config` still does.
    if let Some(cwd) = cwd.as_deref() {
        candidates.push(cwd.join(".octomesh").join("state.db"));
    }
    if let Some(db) = non_empty_env("OCTOMESH_DB") {
        candidates.push(db);
    }
    if let Some(config) = non_empty_env("OCTOMESH_CONFIG") {
        candidates.push(sibling_db(&config));
        candidates.push(workspace_db(&config));
    }
    for dir in global_config_dirs() {
        candidates.push(dir.join("state.db"));
    }
    let current = current_root
        .canonicalize()
        .unwrap_or_else(|_| current_root.to_owned());
    candidates.into_iter().find(|db| {
        let jobs = Jobs::new(&db.canonicalize().unwrap_or_else(|_| db.clone()));
        let root = jobs
            .root()
            .canonicalize()
            .unwrap_or_else(|_| jobs.root().to_owned());
        root != current && jobs.contains(id)
    })
}

fn error_message(err: &anyhow::Error, jobs_root: &Path) -> String {
    let mut message = format!("{err:#}");
    if let Some(JobError::Unknown { id, .. }) = err.chain().find_map(|c| c.downcast_ref()) {
        if let Some(db) = other_store_for(id, jobs_root) {
            message.push_str(&format!(
                "; job exists under {db}; pass --db {db}",
                db = db.display()
            ));
        }
    }
    message
}

/// Write one line of machine output to stdout. A closed pipe or full disk is
/// not retried and never panics: it costs one diagnostic line on stderr and
/// the caller keeps the exit status it already chose
/// (`docs/PLATFORM_CONTRACT.md`, section 2.1).
fn emit_stdout(text: &str) {
    use std::io::Write as _;
    let mut out = std::io::stdout().lock();
    if let Err(err) = writeln!(out, "{text}").and_then(|()| out.flush()) {
        let _ = writeln!(std::io::stderr(), "octo: could not write to stdout: {err}");
    }
}

/// Print the CLI error contract: one JSON object on stdout and the message on
/// stderr. Returns the exit status for the error class.
fn report_error(err: &anyhow::Error, paths: &ResolvedPaths) -> i32 {
    let (code, exit) = classify_error(err);
    let message = error_message(err, &paths.jobs_root);
    emit_stdout(&error_payload(code, &message, paths).to_string());
    eprintln!("Error: {message}");
    exit
}

/// Version tag of the Octomesh CLI error object
/// (`schemas/cli-error.v1.schema.json`, ADR 0002).
const CLI_ERROR_SCHEMA: &str = "cli-error/1";

fn error_payload(code: &str, message: &str, paths: &ResolvedPaths) -> Value {
    json!({
        "schema_version": CLI_ERROR_SCHEMA,
        "error": {
            "code": code,
            "message": message,
            "config": path_text(&paths.config),
            "db": path_text(&paths.db),
        }
    })
}

fn finish(result: Result<i32>, paths: &ResolvedPaths) -> Result<()> {
    let exit = match result {
        Ok(exit) => exit,
        Err(err) => report_error(&err, paths),
    };
    if exit != 0 {
        use std::io::Write as _;
        let _ = std::io::stdout().flush();
        std::process::exit(exit);
    }
    Ok(())
}

/// The subcommand and global `--config` / `--db` values of a raw command
/// line that clap rejected.
#[derive(Default)]
struct RawArgs {
    command: Option<String>,
    config: Option<PathBuf>,
    db: Option<PathBuf>,
}

/// Whether a raw token can be the value of `--config` / `--db`. Like clap,
/// an option-looking token is not a value, so `--config --mode x` leaves the
/// config unset instead of reporting `--mode` as the config path.
fn is_option_value(arg: &std::ffi::OsStr) -> bool {
    let bytes = arg.as_encoded_bytes();
    // Empty, or `-x` / `--x`; a lone `-` is a value (stdin by convention).
    !matches!(bytes, [] | [b'-', _, ..])
}

/// The value of `--name=value`, keeping non-UTF-8 bytes intact on Unix.
fn inline_value(arg: &std::ffi::OsStr, prefix: &str) -> Option<PathBuf> {
    #[cfg(unix)]
    let value = {
        use std::os::unix::ffi::OsStrExt;
        arg.as_bytes()
            .strip_prefix(prefix.as_bytes())
            .map(std::ffi::OsStr::from_bytes)?
    };
    #[cfg(not(unix))]
    let value = std::ffi::OsStr::new(arg.to_str()?.strip_prefix(prefix)?);
    // A value bound with `=` is taken verbatim, even `-state.db`; only a
    // separate token can be mistaken for the next option.
    (!value.is_empty()).then(|| PathBuf::from(value))
}

fn scan_raw_args(args: impl IntoIterator<Item = std::ffi::OsString>) -> RawArgs {
    let mut raw = RawArgs::default();
    let mut args = args.into_iter().peekable();
    while let Some(arg) = args.next() {
        let text = arg.to_string_lossy();
        let slot = match text.as_ref() {
            "--config" => &mut raw.config,
            "--db" => &mut raw.db,
            "--" => break,
            _ => {
                if text.starts_with("--config=") {
                    raw.config = inline_value(&arg, "--config=");
                } else if text.starts_with("--db=") {
                    raw.db = inline_value(&arg, "--db=");
                } else if raw.command.is_none() && !text.starts_with('-') {
                    raw.command = Some(text.into_owned());
                }
                continue;
            }
        };
        *slot = args.next_if(|v| is_option_value(v)).map(PathBuf::from);
    }
    raw
}

/// Clap usage errors for the commands with a JSON error contract (`ask`,
/// `job`) print the same envelope as runtime errors, including a missing
/// `job` subcommand. Explicit help, version and all other commands keep
/// clap's own behavior.
fn usage_error(err: clap::Error) -> ! {
    use clap::error::ErrorKind;
    let raw = scan_raw_args(std::env::args_os().skip(1));
    let informational = matches!(
        err.kind(),
        ErrorKind::DisplayHelp | ErrorKind::DisplayVersion
    );
    let Some(command) = raw
        .command
        .as_deref()
        .filter(|command| matches!(*command, "ask" | "job"))
        .filter(|_| !informational)
    else {
        err.exit();
    };
    let message = if err.kind() == ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand {
        format!("'octo {command}' requires a subcommand or argument; see 'octo {command} --help'")
    } else {
        let rendered = err.render().to_string();
        let summary = rendered.split("\n\n").next().unwrap_or_default();
        let summary = summary.trim().trim_start_matches("error:").trim();
        summary.split_whitespace().collect::<Vec<_>>().join(" ")
    };
    let paths = resolve_paths(raw.config, raw.db);
    emit_stdout(&error_payload("invalid_request", &message, &paths).to_string());
    let _ = err.print();
    std::process::exit(2);
}

fn env_router_context() -> (u32, Vec<String>) {
    let min_depth = std::env::var("OCTOMESH_DEPTH")
        .ok()
        .and_then(|s| s.parse::<u32>().ok())
        .map(|d| d.saturating_add(1))
        .unwrap_or(0);

    let ancestors = std::env::var("OCTOMESH_CALLER_CHAIN")
        .ok()
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(String::from)
                .collect()
        })
        .unwrap_or_default();

    (min_depth, ancestors)
}

#[tokio::main]
async fn main() -> Result<()> {
    // Strictly direct all logs to stderr so stdout remains clean for CLI / MCP JSON-RPC output
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => usage_error(err),
    };

    match cli.command {
        Commands::Init { sync_agents, force } => {
            let cfg_path = cli.config.unwrap_or_else(|| PathBuf::from("octomesh.toml"));
            cmd_init(&cfg_path, sync_agents, force)
        }
        Commands::Status { json } => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            cmd_status(&paths, json)
        }
        Commands::Reset { peer } => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            cmd_reset(&paths.config, &paths.db, peer.as_deref())
        }
        Commands::Ask {
            target,
            prompt,
            caller,
            depth,
            include_diff,
            readonly,
            mode,
            working_dir,
            model,
            queue_timeout,
        } => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            let queue_timeout = queue_timeout
                .as_deref()
                .map(|value| {
                    value
                        .parse::<u64>()
                        .map_err(|_| MeshError::InvalidOption(queue_timeout_detail()))
                })
                .transpose();
            let resolved_caller = caller
                .or_else(|| std::env::var("OCTOMESH_DEFAULT_CALLER").ok())
                .unwrap_or_else(|| "human-cli".to_string());
            let explicit_agent = mode.as_deref() == Some("agent");
            let result = if let Err(err) = check_readonly_mode(readonly, explicit_agent) {
                Err(err.into())
            } else if let Err(err) = queue_timeout {
                Err(err.into())
            } else {
                cmd_ask(
                    &paths,
                    RouteRequest {
                        target,
                        prompt,
                        caller: resolved_caller,
                        depth,
                        include_diff,
                        readonly,
                        mode: if explicit_agent {
                            RequestMode::Agent
                        } else {
                            RequestMode::Quick
                        },
                        working_dir,
                        model,
                        queue_timeout_secs: queue_timeout.ok().flatten(),
                    },
                )
                .await
                .map(|()| 0)
            };
            finish(result, &paths)
        }
        Commands::Job { command } => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            let result = cmd_job(&paths.db, command).await;
            finish(result, &paths)
        }
        Commands::RunJob { directory } => jobs::run(&directory).await,
        Commands::Send {
            target,
            message,
            author,
            ref_task,
        } => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            cmd_send(
                &paths.config,
                &paths.db,
                &target,
                &message,
                author,
                ref_task,
            )
        }
        Commands::Inbox {
            peer,
            all,
            mark_read,
        } => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            cmd_inbox(&paths.config, &paths.db, peer, all, mark_read)
        }
        Commands::McpServe => {
            let paths = resolve_paths(cli.config, cli.db);
            paths.emit_warnings();
            cmd_mcp_serve(&paths).await
        }
        Commands::Workspace { command } => cmd_workspace(command),
    }
}

async fn cmd_job(db: &Path, command: JobCommand) -> Result<i32> {
    let jobs = Jobs::new(&db.canonicalize().unwrap_or_else(|_| db.to_owned()));
    let value = match command {
        JobCommand::Status { job_id } => serde_json::to_value(jobs.status(&job_id)?)?,
        JobCommand::Result { job_id } => {
            let (status, outcome) = jobs.result(&job_id)?;
            json!({"status": status, "outcome": outcome})
        }
        JobCommand::Cancel { job_id } => serde_json::to_value(jobs.cancel(&job_id)?)?,
        JobCommand::Wait {
            job_id,
            timeout,
            interval,
        } => return wait_job(&jobs, &job_id, timeout, interval).await,
    };
    emit_stdout(&serde_json::to_string_pretty(&value)?);
    Ok(0)
}

async fn wait_job(jobs: &Jobs, job_id: &str, timeout: u64, interval: u64) -> Result<i32> {
    let deadline = match timeout {
        0 => None,
        secs => Some(
            Instant::now()
                .checked_add(Duration::from_secs(secs))
                .ok_or_else(|| {
                    MeshError::InvalidRequest(format!(
                        "--timeout {secs} is too large; use 0 to wait without a deadline"
                    ))
                })?,
        ),
    };
    let interval = Duration::from_millis(interval.max(10));
    loop {
        let status = jobs.status(job_id)?;
        if status.is_terminal() {
            emit_stdout(&serde_json::to_string_pretty(&status)?);
            return Ok(if status.succeeded() { 0 } else { 5 });
        }
        let pause = match deadline {
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    let mut value = serde_json::to_value(&status)?;
                    value["wait_timed_out"] = json!(true);
                    emit_stdout(&serde_json::to_string_pretty(&value)?);
                    return Ok(124);
                }
                interval.min(left)
            }
            None => interval,
        };
        tokio::time::sleep(pause).await;
    }
}

fn active_workspace(cwd: &Path) -> Option<Workspace> {
    Workspace::discover(cwd).filter(|workspace| workspace.ensure_dirs(false).is_ok())
}

fn cmd_workspace(command: WorkspaceCommand) -> Result<()> {
    let cwd = std::env::current_dir()?;
    let workspace = Workspace::discover(&cwd)
        .context("No OctoMesh project found. Run octo init at the project root first")?;
    match command {
        WorkspaceCommand::Init | WorkspaceCommand::Info => {
            workspace.ensure_dirs(matches!(command, WorkspaceCommand::Init))?;
            println!("{}", serde_json::to_string_pretty(&workspace)?);
        }
        WorkspaceCommand::Publish { file } => {
            println!("{}", workspace.publish(&file)?.display());
        }
        WorkspaceCommand::Backup(args) => backup::run(&workspace, args)?,
    }
    Ok(())
}

fn cmd_init(config_path: &Path, sync_agents: bool, force: bool) -> Result<()> {
    if !config_path.exists() || force {
        if let Some(parent) = config_path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }
        fs::write(config_path, DEFAULT_CONFIG_TOML)
            .with_context(|| format!("Failed to write {}", config_path.display()))?;
        println!("Created {}", config_path.display());
    } else {
        println!(
            "Skipped {} (already exists; pass --force to overwrite)",
            config_path.display()
        );
    }

    let octo_dir = Path::new(".octomesh");
    fs::create_dir_all(octo_dir)?;
    let protocol_path = octo_dir.join("PROTOCOL.md");
    if !protocol_path.exists() || force {
        fs::write(&protocol_path, DEFAULT_PROTOCOL_MD)?;
        println!("Created {}", protocol_path.display());
    }

    if sync_agents {
        let marker = "## Octomesh P2P Agent Mesh";
        let snippet = "\n## Octomesh P2P Agent Mesh\n\nThis repository uses `octomesh-cli` (`octo`) for peer-to-peer agent delegation and failover across `claude`, `codex`, `vibe`, and `agy`.\nRead `.octomesh/PROTOCOL.md` before invoking `mesh_ask` or `mesh_handoff`.\n";

        for filename in ["AGENTS.md", "CLAUDE.md"] {
            let p = Path::new(filename);
            if p.exists() {
                let existing = fs::read_to_string(p)?;
                if !existing.contains(marker) {
                    let mut updated = existing;
                    updated.push_str(snippet);
                    fs::write(p, updated)?;
                    println!("Appended mesh instructions to {filename}");
                }
            } else if filename == "AGENTS.md" {
                fs::write(p, snippet.trim_start())?;
                println!("Created {filename} with mesh instructions");
            }
        }
    }

    Ok(())
}

fn cmd_reset(config_path: &Path, db_path: &Path, peer: Option<&str>) -> Result<()> {
    let config = load_config(config_path)?;
    let board = Blackboard::open(db_path)?;
    let peer_names: Vec<String> = config.peers.keys().cloned().collect();
    board.ensure_peers(&peer_names)?;

    let affected = board.reset_peer_health(peer)?;
    match peer {
        Some(name) => println!("Reset peer '{name}' ({affected} row updated)"),
        None => println!("Reset all peers ({affected} rows updated)"),
    }
    Ok(())
}

fn cmd_status(paths: &ResolvedPaths, as_json: bool) -> Result<()> {
    let config = load_config(&paths.config)?;
    let board = Blackboard::open(&paths.db)?;
    let peer_names: Vec<String> = config.peers.keys().cloned().collect();
    board.ensure_peers(&peer_names)?;

    if as_json {
        let peers: Vec<_> = board
            .list_peer_states()?
            .into_iter()
            .map(|state| {
                let mut peer = json!(state);
                peer["adapter"] = json!(config
                    .peers
                    .get(&state.peer_name)
                    .map(|p| p.adapter.as_str()));
                peer["max_concurrent"] = json!(config.max_concurrent_for_peer(&state.peer_name));
                peer["configured"] = json!(config.peers.contains_key(&state.peer_name));
                peer
            })
            .collect();
        let payload = json!({
            "config": path_text(&paths.config),
            "config_source": paths.config_source,
            "db": path_text(&paths.db),
            "db_source": paths.db_source,
            "jobs_root": path_text(&paths.jobs_root),
            "warnings": paths.warnings,
            "max_depth": config.max_depth,
            "roles": config.roles,
            "peers": peers,
            "recent_handoffs": board.recent_handoffs(5)?,
        });
        println!("{}", serde_json::to_string_pretty(&payload)?);
        return Ok(());
    }

    println!("=== Octomesh Status ===");
    println!(
        "Config: {} (source: {})",
        paths.config.display(),
        paths.config_source
    );
    println!(
        "State DB: {} (source: {})",
        paths.db.display(),
        paths.db_source
    );
    println!("Jobs: {}", paths.jobs_root.display());
    println!("Max Delegation Depth: {}", config.max_depth);
    println!("\n[Roles]");
    let mut roles: Vec<_> = config.roles.iter().collect();
    roles.sort_by_key(|(k, _)| *k);
    for (role, chain) in roles {
        println!("  {:<14} -> {}", role, chain.join(" -> "));
    }

    println!("\n[Peers]");
    for state in board.list_peer_states()? {
        let adapter = config
            .peers
            .get(&state.peer_name)
            .map(|p| p.adapter.as_str())
            .unwrap_or("unknown");
        let cd_display = match state.cooldown_until {
            Some(dt) => format!("until {}", dt.to_rfc3339()),
            None => "-".to_string(),
        };
        println!(
            "  {:<16} adapter={:<10} health={:<12} cooldown={} slots={}/{} queued={}",
            state.peer_name,
            adapter,
            state.health.as_str(),
            cd_display,
            state.slots_in_use,
            config.max_concurrent_for_peer(&state.peer_name),
            state.queue_length,
        );
    }

    let handoffs = board.recent_handoffs(5)?;
    if !handoffs.is_empty() {
        println!("\n[Recent Handoffs]");
        for h in handoffs {
            println!("  #{} [{}] {}: {}", h.id, h.author, h.task_title, h.summary);
        }
    }

    Ok(())
}

/// Build a router from an already loaded config. `config_path` must be the
/// absolute config path as selected (not canonicalized): it only names the
/// file for nested callbacks and is not read here, so a worker running from a
/// snapshot does not need the file to still exist. Keeping the selected path
/// (for example a workspace `octomesh.toml` symlink) means a callback reads
/// the config that path selects now, not a target the symlink no longer
/// points to. Admission reads the live `max_concurrent` through the same path.
///
/// `runner_base` is the directory the adapter runner starts in by default and
/// that a relative `adapter_runner_dir` is resolved against (see
/// `ResolvedPaths::runner_base`); `cwd` stays the base for the caller's
/// relative `working_dir`. A nested callback keeps the inherited runner dir.
pub(crate) fn mesh_router(
    config_path: &Path,
    config: MeshConfig,
    db_path: &Path,
    cwd: &Path,
    runner_base: &Path,
) -> Result<MeshRouter> {
    mesh_router_with(config_path, config, db_path, cwd, runner_base, None)
}

/// `mesh_router` with a startup bound: `bound` limits how long startup waits
/// for the SQLite lock, including peer registration, and lets a cancellation
/// end the wait; afterwards the default wait applies again.
pub(crate) fn mesh_router_with(
    config_path: &Path,
    mut config: MeshConfig,
    db_path: &Path,
    cwd: &Path,
    runner_base: &Path,
    bound: Option<octo_core::StartupBound<'_>>,
) -> Result<MeshRouter> {
    // Configs parsed from bytes (and job snapshots) carry no source path;
    // without it admission would freeze `max_concurrent` at its loaded value.
    if config.source_path.is_none() {
        config.source_path =
            Some(std::path::absolute(config_path).unwrap_or_else(|_| config_path.to_owned()));
    }
    let board = Blackboard::open_until(db_path, bound)?;
    if let Some(bound) = bound {
        // Register peers here so the write is bounded; the router's own
        // registration then finds the rows and its failure is ignored.
        let peer_names: Vec<String> = config.peers.keys().cloned().collect();
        board.ensure_peers_until(&peer_names, bound)?;
    }
    let db_path = db_path.canonicalize()?;
    let board = board.with_worker_locks(Jobs::root_for(&db_path));
    let startup_board = board.clone();
    let (min_depth, ancestors) = env_router_context();
    let runner_dir = if min_depth > 0 {
        std::env::var_os("OCTOMESH_RUNNER_DIR").map(PathBuf::from)
    } else {
        None
    }
    .or_else(|| {
        config
            .adapter_runner_dir
            .as_ref()
            .map(|dir| runner_base.join(dir))
    })
    .unwrap_or_else(|| runner_base.to_owned());
    config.adapter_runner_dir = Some(runner_dir.clone());
    let router = MeshRouter::new(config, board, cwd);
    startup_board.restore_lock_wait()?;
    Ok(router
        .with_env_context(min_depth, ancestors)
        .with_callback_env(std::collections::HashMap::from([
            ("OCTOMESH_CONFIG".into(), config_path.as_os_str().to_owned()),
            ("OCTOMESH_DB".into(), db_path.into_os_string()),
            ("OCTOMESH_RUNNER_DIR".into(), runner_dir.into_os_string()),
            (
                "OCTOMESH_BIN".into(),
                std::env::current_exe()?.into_os_string(),
            ),
        ])))
}

struct AskRuntime<'a> {
    router: MeshRouter,
    config: &'a Path,
    /// `config` as an absolute path without resolving symlinks. Detached jobs
    /// run from a snapshot and only hand this path to nested callbacks, which
    /// must read the file the selected path names when they start.
    selected_config: PathBuf,
    db: PathBuf,
    cwd: &'a Path,
    jobs: Jobs,
    /// Config file bytes the router was built from (the same read), to
    /// detect later edits.
    config_snapshot: Vec<u8>,
    /// Whether the startup config was a regular file. A stream cannot be
    /// read again, but a regular file replaced by a stream is an edit.
    config_regular: bool,
}

#[derive(Serialize)]
#[serde(untagged)]
enum AskResult {
    Quick(RouteResult),
    Agent(jobs::JobStatus),
}

impl<'a> AskRuntime<'a> {
    fn new(config: &'a Path, db: &Path, cwd: &'a Path, runner_base: &Path) -> Result<Self> {
        let LoadedConfig {
            config: loaded,
            raw: config_snapshot,
            regular: config_regular,
        } = read_config(config)?;
        let selected_config = std::path::absolute(config)?;
        let router = mesh_router(&selected_config, loaded, db, cwd, runner_base)?;
        let db = db.canonicalize()?;
        let jobs = Jobs::new(&db);
        Ok(Self {
            router,
            config,
            selected_config,
            db,
            cwd,
            jobs,
            config_snapshot,
            config_regular,
        })
    }

    /// Whether the config file changed since this runtime loaded it, and the
    /// (sanitized) load error if the edited file is not a valid config. Edits
    /// only take effect after a restart, for quick requests and detached
    /// jobs alike. A config stream cannot be read again, so a stream that was
    /// the startup config never reports a pending edit; a regular startup
    /// file replaced by a stream does. Neither case blocks the caller.
    fn config_reload_state(&self) -> (bool, Option<String>) {
        let current = reread_config_bytes(self.config).map_err(|source| ConfigError::Io {
            path: self.config.to_owned(),
            source,
        });
        match current {
            Ok(None) if !self.config_regular => (false, None),
            Ok(None) => (
                true,
                Some(format!(
                    "Config {} is no longer a regular file and cannot be reloaded",
                    self.config.display()
                )),
            ),
            Ok(Some(bytes)) if bytes == self.config_snapshot => (false, None),
            Ok(Some(bytes)) => (
                true,
                parse_config(self.config, &bytes)
                    .err()
                    .map(|e| format!("{e:#}")),
            ),
            Err(err) => (true, Some(err.to_string())),
        }
    }

    async fn dispatch(&self, mut req: RouteRequest) -> Result<AskResult> {
        // An explicit readonly request never silently becomes a quick run of
        // an agent request, whichever front end built it.
        check_readonly_mode(req.readonly, req.mode == RequestMode::Agent)?;
        if let Some(peer) = env_router_context().1.last() {
            req.caller.clone_from(peer);
        }
        req.readonly |= inherited_readonly();
        match req.effective_mode() {
            RequestMode::Quick => Ok(AskResult::Quick(self.router.route(req).await?)),
            // The worker runs with the configuration this runtime serves, not
            // whatever the file holds when the worker starts.
            RequestMode::Agent => Ok(AskResult::Agent(self.jobs.submit(
                &self.router,
                &self.selected_config,
                &self.db,
                self.cwd,
                req,
            )?)),
        }
    }
}

async fn cmd_ask(paths: &ResolvedPaths, req: RouteRequest) -> Result<()> {
    let cwd = std::env::current_dir()?;
    let runner_base = paths.runner_base(&cwd);
    let runtime = AskRuntime::new(&paths.config, &paths.db, &cwd, &runner_base)?;
    if req.mode == RequestMode::Agent && !req.readonly && inherited_readonly() {
        eprintln!("octo: warning: {INHERITED_READONLY_WARNING}");
    }
    match runtime.dispatch(req).await? {
        AskResult::Quick(res) => {
            emit_stdout(&format!(
                "[octo] resolved_peer={} adapter={} task_id={}\n{}",
                res.resolved_peer, res.adapter, res.task_id, res.output
            ));
        }
        AskResult::Agent(status) => emit_stdout(&serde_json::to_string_pretty(&status)?),
    }
    Ok(())
}

/// Rejection of a queue timeout that is not an integer (CLI and MCP).
fn queue_timeout_detail() -> String {
    format!(
        "queue_timeout_secs must be an integer between 1 and {}",
        octo_core::router::MAX_REQUEST_QUEUE_TIMEOUT_SECS
    )
}

/// A non-negative JSON integer, including integral decimals such as `1.0`
/// that JSON Schema also accepts as `integer`.
fn json_integer(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| {
        value
            .as_f64()
            .filter(|secs| secs.fract() == 0.0 && (0.0..=u64::MAX as f64).contains(secs))
            .map(|secs| secs as u64)
    })
}

fn default_identity(arg: Option<String>) -> String {
    arg.or_else(|| std::env::var("OCTOMESH_DEFAULT_CALLER").ok())
        .unwrap_or_else(|| "human-cli".to_string())
}

fn expand_recipients(config: &MeshConfig, target: &str) -> Result<Vec<String>> {
    if target == "*" {
        return Ok(vec!["*".to_string()]);
    }
    config
        .resolve_candidates(target)
        .ok_or_else(|| anyhow::anyhow!("Unknown target '{target}' (not a peer, role, or '*')"))
}

fn cmd_send(
    config_path: &Path,
    db_path: &Path,
    target: &str,
    message: &str,
    author: Option<String>,
    ref_task: Option<String>,
) -> Result<()> {
    let config = load_config(config_path)?;
    let board = Blackboard::open(db_path)?;
    let author = default_identity(author);
    let recipients = expand_recipients(&config, target)?;
    let ids = board.send_messages(&author, &recipients, message, ref_task.as_deref())?;
    let ids_str = ids
        .iter()
        .map(|i| i.to_string())
        .collect::<Vec<_>>()
        .join(", ");
    println!("[octo] sent message from '{author}' to '{target}' (ids: {ids_str})");
    Ok(())
}

fn cmd_inbox(
    config_path: &Path,
    db_path: &Path,
    peer: Option<String>,
    all: bool,
    mark_read: bool,
) -> Result<()> {
    load_config(config_path)?;
    let board = Blackboard::open(db_path)?;
    let peer = default_identity(peer);
    let page = board.read_inbox(&peer, !all, 50, mark_read)?;
    if mark_read {
        let marked = page.marked_read;
        println!("[octo] marked {marked} message(s) as read for '{peer}'");
    }
    println!("=== Inbox for '{peer}' (unread: {}) ===", page.unread);
    if page.messages.is_empty() {
        println!("  (empty)");
    }
    for m in page.messages {
        let ref_part = m
            .ref_task
            .as_deref()
            .map(|t| format!(" [ref_task={t}]"))
            .unwrap_or_default();
        let read_part = if m.read_at.is_some() { " (read)" } else { "" };
        println!(
            "#{} from={} to={}{}{} at={}\n  {}",
            m.id,
            m.sender,
            m.recipient,
            ref_part,
            read_part,
            m.created_at.to_rfc3339(),
            m.body
        );
    }
    Ok(())
}

#[derive(Debug, Deserialize)]
struct JsonRpcRequest {
    #[allow(dead_code)]
    jsonrpc: Option<String>,
    id: Option<Value>,
    method: String,
    #[serde(default)]
    params: Value,
}

async fn cmd_mcp_serve(paths: &ResolvedPaths) -> Result<()> {
    let (config_path, db_path) = (paths.config.as_path(), paths.db.as_path());
    let cwd = std::env::current_dir()?;
    let workspace = active_workspace(&cwd);
    let runner_base = paths.runner_base(&cwd);
    let runtime = AskRuntime::new(config_path, db_path, &cwd, &runner_base)?;

    info!(
        config = %config_path.display(),
        db = %db_path.display(),
        "Starting octo MCP server on stdio"
    );

    let stdin = io::stdin();
    let mut reader = BufReader::new(stdin).lines();
    let mut stdout = io::stdout();

    while let Some(line) = reader.next_line().await? {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let req: JsonRpcRequest = match serde_json::from_str(trimmed) {
            Ok(r) => r,
            Err(e) => {
                error!("Failed to parse JSON-RPC frame: {e}");
                let err_resp = json!({
                    "jsonrpc": "2.0",
                    "id": Value::Null,
                    "error": { "code": -32700, "message": format!("Parse error: {e}") }
                });
                write_json_line(&mut stdout, &err_resp).await?;
                continue;
            }
        };

        // Notifications (no `id`) do not receive a response in JSON-RPC 2.0
        let Some(req_id) = req.id.clone() else {
            continue;
        };

        let response = handle_mcp_request(
            &runtime,
            workspace.as_ref(),
            req_id,
            &req.method,
            &req.params,
        )
        .await;
        write_json_line(&mut stdout, &response).await?;
    }

    Ok(())
}

async fn write_json_line(stdout: &mut io::Stdout, payload: &Value) -> Result<()> {
    let serialized = serde_json::to_string(payload)?;
    stdout.write_all(serialized.as_bytes()).await?;
    stdout.write_all(b"\n").await?;
    stdout.flush().await?;
    Ok(())
}

async fn handle_mcp_request(
    runtime: &AskRuntime<'_>,
    workspace: Option<&Workspace>,
    id: Value,
    method: &str,
    params: &Value,
) -> Value {
    match method {
        "initialize" => {
            let negotiated = params
                .get("protocolVersion")
                .and_then(|v| v.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or("2024-11-05");
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "protocolVersion": negotiated,
                    "capabilities": {
                        "tools": {}
                    },
                    "serverInfo": {
                        "name": "octomesh-cli",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }
            })
        }
        "ping" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {}
        }),
        "resources/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "resources": [] }
        }),
        "prompts/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": { "prompts": [] }
        }),
        "tools/list" => json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "tools": [
                    {
                        "name": "mesh_workspace",
                        "description": "Locate the current project's local shared files directory.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": false
                        }
                    },
                    {
                        "name": "mesh_status",
                        "description": "List available peers (claude, codex, vibe, agy), failover role chains, cooldown states, and recent handoffs from the SQLite blackboard.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {},
                            "additionalProperties": false
                        }
                    },
                    {
                        "name": "mesh_ask",
                        "description": "Delegate to a peer or role with failover. Agent mode returns a job id for polling.",
                        "inputSchema": {
                            "type": "object",
                            "required": ["target", "prompt", "caller"],
                            "properties": {
                                "target": { "type": "string", "description": "Configured peer name (including D-Bus window peers) or role ('coder', 'reviewer', 'fast', 'demo')" },
                                "prompt": { "type": "string", "description": "Task instructions or review request" },
                                "caller": { "type": "string", "description": "Your own peer/agent identifier to prevent self-invocation loops. The last entry in OCTOMESH_CALLER_CHAIN takes precedence when present." },
                                "depth": { "type": "integer", "default": 1, "description": "Current delegation hop depth (increment by 1 when forwarding)" },
                                "include_diff": { "type": "boolean", "default": false, "description": "Include git status and truncated git diff in context" },
                                "readonly": { "type": "boolean", "default": false, "description": "Force quick read-only mode; rejected together with mode 'agent'" },
                                "mode": { "type": "string", "enum": ["quick", "agent"], "default": "quick" },
                                "working_dir": { "type": "string", "description": "Existing working directory. Required in agent mode." },
                                "model": { "type": "string", "pattern": "^[A-Za-z0-9][A-Za-z0-9._:/@-]{0,127}$", "description": "Model for this request only (overrides the peer's configured model). Requires a single-peer target whose adapter can select a model and whose configured args carry no model flag. Rejections start with invalid_request." },
                                "queue_timeout_secs": { "type": "integer", "minimum": 1, "maximum": 86400, "description": "Queue budget in seconds for an agent job (overrides the configured queue_timeout_secs). One budget covers worker startup including SQLite lock waits, every peer queue wait and a short cooldown wait on the last candidate. With failover_when_busy no peer queue is joined, but startup lock waits are still bounded by it. Ignored in quick mode. Values outside 1..=86400 are rejected with invalid_request." }
                            }
                        }
                    },
                    job_tool("mesh_job_status", "Poll a detached agent job."),
                    job_tool("mesh_job_result", "Fetch a detached agent job's final result or current status."),
                    job_tool("mesh_job_cancel", "Request cancellation of a detached agent job."),
                    {
                        "name": "mesh_handoff",
                        "description": "Record a structured task checkpoint/summary to the SQLite blackboard so another terminal or agent can resume seamlessly.",
                        "inputSchema": {
                            "type": "object",
                            "required": ["author", "task_title", "summary", "next_steps"],
                            "properties": {
                                "author": { "type": "string", "description": "Peer/agent recording the handoff" },
                                "task_title": { "type": "string", "description": "Short title of the active workstream" },
                                "summary": { "type": "string", "description": "Completed work and current state" },
                                "next_steps": { "type": "string", "description": "Concrete remaining actions for the next peer" }
                            }
                        }
                    },
                    {
                        "name": "mesh_send",
                        "description": "Send an async structured message to a peer, role members, or '*' (broadcast) on the SQLite blackboard mailbox.",
                        "inputSchema": {
                            "type": "object",
                            "required": ["target", "message"],
                            "properties": {
                                "target": { "type": "string", "description": "Peer name, role (delivered to each member), or '*' (broadcast)" },
                                "message": { "type": "string", "description": "Short structured message body" },
                                "author": { "type": "string", "description": "Your peer/agent identifier" },
                                "ref_task": { "type": "string", "description": "Optional task_id from mesh_ask this message refers to" }
                            }
                        }
                    },
                    {
                        "name": "mesh_inbox",
                        "description": "List your direct messages and broadcasts. Optionally mark this page as read for your peer.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {
                                "peer": { "type": "string", "description": "Your peer/agent identifier (defaults to $OCTOMESH_DEFAULT_CALLER or human-cli)" },
                                "unread_only": { "type": "boolean", "default": true, "description": "Only unread messages" },
                                "mark_read": { "type": "boolean", "default": false, "description": "Mark listed messages as read" },
                                "limit": { "type": "integer", "minimum": 0, "maximum": 100, "default": 20, "description": "Max messages to return" }
                            }
                        }
                    }
                ]
            }
        }),
        "tools/call" => handle_tool_call(runtime, workspace, id, params).await,
        _ => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32601,
                "message": format!("Method not found: {method}")
            }
        }),
    }
}

fn job_tool(name: &str, description: &str) -> Value {
    json!({
        "name": name,
        "description": description,
        "inputSchema": {
            "type": "object",
            "required": ["job_id"],
            "properties": {"job_id": {"type": "string"}},
            "additionalProperties": false
        }
    })
}

async fn handle_tool_call(
    runtime: &AskRuntime<'_>,
    workspace: Option<&Workspace>,
    id: Value,
    params: &Value,
) -> Value {
    let router = &runtime.router;
    let tool_name = params.get("name").and_then(|v| v.as_str()).unwrap_or("");
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));

    match tool_name {
        "mesh_workspace" => {
            if let Some(workspace) = workspace {
                mcp_text_result(
                    id,
                    json!({
                        "project_root": path_text(&workspace.project_root),
                        "files": path_text(&workspace.files),
                        "inbox": path_text(&workspace.inbox),
                    })
                    .to_string(),
                    false,
                )
            } else {
                mcp_text_result(id, "Run octo workspace init in this project".into(), true)
            }
        }
        "mesh_status" => {
            // Report the configuration that actually serves mesh_ask. Edits
            // to the file are surfaced as pending until the server restarts.
            let config = router.config();
            let (reload_pending, reload_error) = runtime.config_reload_state();
            let peers: Vec<_> = router
                .blackboard()
                .list_peer_states()
                .unwrap_or_default()
                .into_iter()
                .map(|state| {
                    // The blackboard is shared with other configs and CLI
                    // runs; only `configured` peers can serve this server.
                    // `max_concurrent` is the live limit admission enforces.
                    let capacity = router.capacity(&state.peer_name);
                    let configured = config.peers.contains_key(&state.peer_name);
                    let mut peer = json!(state);
                    peer["max_concurrent"] = json!(capacity);
                    peer["configured"] = json!(configured);
                    // The stored error is another job's adapter output and may
                    // carry its paths or prompt text; MCP callers see only the
                    // typed health state. The key stays for response-shape
                    // compatibility.
                    peer["last_error"] = Value::Null;
                    peer
                })
                .collect();
            let handoffs = router.blackboard().recent_handoffs(5).unwrap_or_default();
            let payload = json!({
                "max_depth": config.max_depth,
                "roles": config.roles,
                "peers": peers,
                "recent_handoffs": handoffs,
                "config_reload_pending": reload_pending,
                "config_reload_error": reload_error,
            });
            mcp_text_result(
                id,
                serde_json::to_string_pretty(&payload).unwrap_or_default(),
                false,
            )
        }
        "mesh_ask" => {
            let target = args
                .get("target")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let prompt = args
                .get("prompt")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let default_caller =
                std::env::var("OCTOMESH_DEFAULT_CALLER").unwrap_or_else(|_| "unknown".to_string());
            let raw_caller = args
                .get("caller")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            let caller = if raw_caller.is_empty() || raw_caller == "unknown" {
                default_caller
            } else {
                raw_caller.to_string()
            };
            let depth = match args
                .get("depth")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
            {
                Ok(depth) => depth.unwrap_or(1),
                Err(_) => return mcp_invalid_request(id, tool_name, "Invalid depth"),
            };
            let include_diff = args
                .get("include_diff")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let readonly = match args.get("readonly") {
                None => false,
                Some(value) => match value.as_bool() {
                    Some(value) => value,
                    None => return mcp_invalid_request(id, tool_name, "Invalid readonly"),
                },
            };

            let mode = match args
                .get("mode")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
            {
                Ok(mode) => mode.unwrap_or_default(),
                Err(_) => {
                    return mcp_invalid_request(id, tool_name, "Invalid mode. Use quick or agent.")
                }
            };
            if let Err(err) = check_readonly_mode(readonly, mode == RequestMode::Agent) {
                return mcp_invalid_request(id, tool_name, &err.to_string());
            }
            let ignored_agent_mode = mode == RequestMode::Agent && inherited_readonly();
            let working_dir = match args.get("working_dir") {
                None => None,
                Some(dir) => match dir.as_str() {
                    Some(dir) => Some(PathBuf::from(dir)),
                    None => return mcp_invalid_request(id, tool_name, "Invalid working_dir"),
                },
            };
            // The schema types both options as non-null, so an explicit null
            // is rejected rather than read as absent.
            let model = match args.get("model") {
                None => None,
                Some(model) => match model.as_str() {
                    Some(model) => Some(model.to_owned()),
                    None => return mcp_invalid_request(id, "mesh_ask", "model must be a string"),
                },
            };
            // Range checks happen in request validation, shared with the CLI.
            let queue_timeout_secs = match args.get("queue_timeout_secs") {
                None => None,
                Some(secs) => match json_integer(secs) {
                    Some(secs) => Some(secs),
                    None => return mcp_invalid_request(id, "mesh_ask", &queue_timeout_detail()),
                },
            };
            match runtime
                .dispatch(RouteRequest {
                    target,
                    prompt,
                    caller,
                    depth,
                    include_diff,
                    readonly,
                    mode,
                    working_dir,
                    model,
                    queue_timeout_secs,
                })
                .await
            {
                Ok(res) => {
                    let mut body = serde_json::to_value(&res).unwrap_or_default();
                    if ignored_agent_mode {
                        body["warning"] = json!(INHERITED_READONLY_WARNING);
                    }
                    let body = serde_json::to_string_pretty(&body).unwrap_or_default();
                    mcp_text_result(id, body, false)
                }
                Err(e) => {
                    let (code, _) = classify_error(&e);
                    mcp_text_result(id, format!("mesh_ask failed: [{code}] {e:#}"), true)
                }
            }
        }
        "mesh_job_status" | "mesh_job_result" | "mesh_job_cancel" => {
            let job_id = args.get("job_id").and_then(Value::as_str).unwrap_or("");
            let reply = (|| -> Result<Value> {
                let jobs = &runtime.jobs;
                Ok(match tool_name {
                    "mesh_job_status" => serde_json::to_value(jobs.status(job_id)?)?,
                    "mesh_job_cancel" => serde_json::to_value(jobs.cancel(job_id)?)?,
                    _ => {
                        let (status, outcome) = jobs.result(job_id)?;
                        json!({"status": status, "outcome": outcome})
                    }
                })
            })();
            match reply {
                Ok(value) => mcp_text_result(id, value.to_string(), false),
                Err(e) => {
                    let (code, _) = classify_error(&e);
                    let message = error_message(&e, runtime.jobs.root());
                    mcp_text_result(id, format!("{tool_name} failed: [{code}] {message}"), true)
                }
            }
        }
        "mesh_handoff" => {
            let default_author =
                std::env::var("OCTOMESH_DEFAULT_CALLER").unwrap_or_else(|_| "unknown".to_string());
            let raw_author = args
                .get("author")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            let author = if raw_author.is_empty() || raw_author == "unknown" {
                default_author.as_str()
            } else {
                raw_author
            };
            let task_title = args
                .get("task_title")
                .and_then(|v| v.as_str())
                .unwrap_or("Untitled");
            let summary = args.get("summary").and_then(|v| v.as_str()).unwrap_or("");
            let next_steps = args
                .get("next_steps")
                .and_then(|v| v.as_str())
                .unwrap_or("");

            match router
                .blackboard()
                .record_handoff(author, task_title, summary, next_steps)
            {
                Ok(rec) => {
                    let body = serde_json::to_string_pretty(&rec).unwrap_or_default();
                    mcp_text_result(id, body, false)
                }
                Err(e) => mcp_text_result(id, format!("mesh_handoff failed: {e}"), true),
            }
        }
        "mesh_send" => {
            let target = args
                .get("target")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let message = args
                .get("message")
                .and_then(|v| v.as_str())
                .unwrap_or("")
                .to_string();
            let raw_author = args
                .get("author")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            let author = default_identity(
                (!raw_author.is_empty() && raw_author != "unknown").then(|| raw_author.to_owned()),
            );
            let ref_task = args
                .get("ref_task")
                .and_then(|v| v.as_str())
                .map(|s| s.to_string());

            let recipients = match expand_recipients(router.config(), &target) {
                Ok(r) => r,
                Err(e) => return mcp_text_result(id, format!("mesh_send failed: {e}"), true),
            };
            match router.blackboard().send_messages(
                &author,
                &recipients,
                &message,
                ref_task.as_deref(),
            ) {
                Ok(ids) => mcp_text_result(id, json!({ "ids": ids }).to_string(), false),
                Err(e) => mcp_text_result(id, format!("mesh_send failed: {e}"), true),
            }
        }
        "mesh_inbox" => {
            let raw_peer = args
                .get("peer")
                .and_then(|v| v.as_str())
                .map(str::trim)
                .unwrap_or("");
            let peer = default_identity(
                (!raw_peer.is_empty() && raw_peer != "unknown").then(|| raw_peer.to_owned()),
            );
            let unread_only = args
                .get("unread_only")
                .and_then(|v| v.as_bool())
                .unwrap_or(true);
            let mark_read = args
                .get("mark_read")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let limit = args
                .get("limit")
                .and_then(|v| v.as_u64())
                .unwrap_or(20)
                .min(100) as usize;

            match router
                .blackboard()
                .read_inbox(&peer, unread_only, limit, mark_read)
            {
                Ok(page) => mcp_text_result(
                    id,
                    json!({
                        "peer": peer,
                        "unread": page.unread,
                        "marked_read": page.marked_read,
                        "messages": page.messages,
                    })
                    .to_string(),
                    false,
                ),
                Err(e) => mcp_text_result(id, format!("mesh_inbox failed: {e}"), true),
            }
        }
        _ => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": {
                "code": -32602,
                "message": format!("Unknown tool: {tool_name}")
            }
        }),
    }
}

/// Early argument validation failure, in the same `[code]` form as runtime
/// tool errors.
fn mcp_invalid_request(id: Value, tool_name: &str, message: &str) -> Value {
    mcp_text_result(
        id,
        format!("{tool_name} failed: [invalid_request] {message}"),
        true,
    )
}

fn mcp_text_result(id: Value, text: String, is_error: bool) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": {
            "content": [
                {
                    "type": "text",
                    "text": text
                }
            ],
            "isError": is_error
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::OsString;

    fn schema() -> Value {
        let path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/cli-error.v1.schema.json");
        serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
    }

    #[test]
    fn every_error_class_is_in_the_versioned_schema() {
        let schema = schema();
        assert_eq!(
            schema["properties"]["schema_version"]["const"],
            CLI_ERROR_SCHEMA
        );
        let codes = &schema["properties"]["error"]["properties"]["code"]["enum"];
        let exits = &schema["$defs"]["exit_codes"]["const"];
        let samples: Vec<anyhow::Error> = vec![
            ConfigError::Validation("x".into()).into(),
            anyhow::anyhow!("anything else"),
            MeshError::InvalidRequest("x".into()).into(),
            MeshError::SelfInvocation { caller: "a".into() }.into(),
            MeshError::MaxDepthExceeded {
                depth: 3,
                max_depth: 2,
            }
            .into(),
            MeshError::UnknownTarget("x".into()).into(),
            JobError::InvalidId(String::new()).into(),
            JobError::Unknown {
                id: "x".into(),
                jobs_root: PathBuf::from("/jobs"),
            }
            .into(),
            MeshError::AllPeersExhausted {
                target: "x".into(),
                attempts: vec![],
            }
            .into(),
            MeshError::QueueTimeout {
                peer: "x".into(),
                seconds: 1,
            }
            .into(),
        ];
        let mut seen = Vec::new();
        for err in &samples {
            let (code, exit) = classify_error(err);
            assert_eq!(exits[code], exit, "{code}");
            seen.push(json!(code));
        }
        seen.sort_by_key(|v| v.to_string());
        let mut listed = codes.as_array().unwrap().clone();
        listed.sort_by_key(|v| v.to_string());
        assert_eq!(seen, listed);
        assert_eq!(exits.as_object().unwrap().len(), listed.len());
    }

    fn scan(args: &[&str]) -> RawArgs {
        scan_raw_args(args.iter().map(OsString::from))
    }

    #[test]
    fn raw_args_never_take_an_option_as_a_path_value() {
        let raw = scan(&["ask", "solo", "x", "--config", "--mode", "bad"]);
        assert_eq!(raw.command.as_deref(), Some("ask"));
        assert!(raw.config.is_none());

        let raw = scan(&["--db", "-x", "job", "status", "--config="]);
        assert_eq!(raw.command.as_deref(), Some("job"));
        assert!(raw.db.is_none());
        assert!(raw.config.is_none());

        let raw = scan(&["--config", "c.toml", "--db=-", "job"]);
        assert_eq!(raw.config, Some(PathBuf::from("c.toml")));
        assert_eq!(raw.db, Some(PathBuf::from("-")));
        assert_eq!(raw.command.as_deref(), Some("job"));

        // A value bound with `=` is a path even when it starts with `-`.
        let raw = scan(&["--db=-state.db", "--config=--c.toml", "ask"]);
        assert_eq!(raw.db, Some(PathBuf::from("-state.db")));
        assert_eq!(raw.config, Some(PathBuf::from("--c.toml")));
        assert_eq!(raw.command.as_deref(), Some("ask"));
    }

    #[cfg(unix)]
    #[test]
    fn raw_args_and_error_payload_keep_non_utf8_paths() {
        use std::os::unix::ffi::OsStringExt;
        let inline = OsString::from_vec(b"--db=st\xffate.db".to_vec());
        let raw = scan_raw_args([OsString::from("job"), inline]);
        let db = raw.db.unwrap();
        assert_eq!(db.as_os_str().as_encoded_bytes(), b"st\xffate.db");

        let paths = ResolvedPaths {
            config: PathBuf::from(OsString::from_vec(b"/c\xff.toml".to_vec())),
            config_source: "flag",
            db: db.clone(),
            db_source: "flag",
            jobs_root: Jobs::root_for(&db),
            warnings: vec![],
        };
        let payload = error_payload("internal", "boom", &paths);
        assert_eq!(payload["error"]["config"], "/c\u{fffd}.toml");
        assert_eq!(payload["error"]["db"], "st\u{fffd}ate.db");
    }

    /// Store-choice keys on Unix keep the format earlier builds wrote (kind
    /// prefix plus raw path bytes), so recorded choices stay valid, and they
    /// round-trip through the NUL-separated choices file.
    #[cfg(unix)]
    #[test]
    fn store_choice_keys_keep_raw_unix_bytes_and_round_trip() {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let cwd = root.join(OsString::from_vec(b"w\xffork".to_vec()));
        fs::create_dir(&cwd).unwrap();
        let former = cwd.join(".octomesh").join("state.db");
        let key = choice_key(&former);
        assert_eq!(key, [b"store:", former.as_os_str().as_bytes()].concat());

        let workspace = root.join(".octomesh").join("state.db");
        assert!(!workspace_chosen(&workspace, &key));
        record_workspace_choice(&workspace, &key);
        assert!(workspace_chosen(&workspace, &key));
        let other = choice_key(&root.join("state.db"));
        assert!(!workspace_chosen(&workspace, &other));
    }

    /// A choice recorded for one former store, or an unqualified directory
    /// entry an earlier build wrote, never counts for a different former store
    /// reached from the same directory (another profile's global DB).
    #[cfg(unix)]
    #[test]
    fn store_choice_is_scoped_to_the_former_store() {
        use std::os::unix::ffi::OsStrExt;
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let cwd = root.join("ws/sub");
        let profile_a = root.join("a/octomesh");
        let profile_b = root.join("b/octomesh");
        for dir in [&cwd, &profile_a, &profile_b] {
            fs::create_dir_all(dir).unwrap();
        }
        let workspace = root.join("ws/.octomesh/state.db");
        let earlier_dir_entry = [b"dir:", cwd.as_os_str().as_bytes()].concat();
        record_workspace_choice(&workspace, &earlier_dir_entry);
        let key_a = choice_key(&profile_a.join("state.db"));
        record_workspace_choice(&workspace, &key_a);
        assert!(workspace_chosen(&workspace, &key_a));
        let key_b = choice_key(&profile_b.join("state.db"));
        assert!(!workspace_chosen(&workspace, &key_b));
    }

    /// The non-Unix key encoding never emits NUL (the entry separator) and
    /// keeps distinct code units, including unpaired surrogates, distinct.
    #[test]
    fn wide_path_encoding_is_nul_free_and_injective() {
        assert_eq!(hex_wide_units("C:\\a".encode_utf16()), b"0043003a005c0061");
        let lone = hex_wide_units([0x0061, 0xd800]);
        let replaced = hex_wide_units([0x0061, 0xfffd]);
        assert_eq!(lone, b"0061d800");
        assert_ne!(lone, replaced);
        assert!(!hex_wide_units([0x0000, 0x0100]).contains(&0));
    }
}
