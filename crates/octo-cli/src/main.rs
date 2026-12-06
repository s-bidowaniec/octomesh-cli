use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use octo_core::{
    Blackboard, MeshConfig, MeshError, MeshRouter, RequestMode, RouteRequest, RouteResult,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::fs;
use std::path::{Path, PathBuf};
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::{error, info};

mod backup;
mod jobs;
mod workspace;
use jobs::Jobs;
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
    /// Path to octomesh.toml configuration file (defaults to ./octomesh.toml, $OCTOMESH_CONFIG, or ~/.config/octomesh/octomesh.toml)
    #[arg(long, global = true)]
    config: Option<PathBuf>,

    /// Path to SQLite blackboard database (defaults to ./.octomesh/state.db, $OCTOMESH_DB, or ~/.config/octomesh/state.db)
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

    /// Display current peer health, cooldown timers, roles, and recent handoffs
    Status,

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

        /// Instruct target agent to operate in strict read-only / audit mode
        #[arg(long)]
        readonly: bool,

        /// Execution mode. Agent mode returns a job id for polling.
        #[arg(long, default_value = "quick", value_parser = ["quick", "agent"])]
        mode: String,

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
    Status { job_id: String },
    Result { job_id: String },
    Cancel { job_id: String },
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

fn resolve_paths(config_arg: Option<PathBuf>, db_arg: Option<PathBuf>) -> (PathBuf, PathBuf) {
    let local_cfg = PathBuf::from("octomesh.toml");
    let global_dirs = global_config_dirs();

    let (config_path, global_dir_used) = if let Some(explicit) = config_arg {
        (explicit, None)
    } else if local_cfg.exists()
        && !(std::env::var_os("OCTOMESH_DEPTH").is_some()
            && std::env::var_os("OCTOMESH_CONFIG").is_some())
    {
        (local_cfg, None)
    } else if let Ok(env_cfg) = std::env::var("OCTOMESH_CONFIG") {
        let p = PathBuf::from(env_cfg);
        let parent = p.parent().map(PathBuf::from);
        (p, parent)
    } else if let Some(found) = global_dirs
        .iter()
        .find(|d| d.join("octomesh.toml").exists())
    {
        (found.join("octomesh.toml"), Some(found.clone()))
    } else {
        (PathBuf::from("octomesh.toml"), None)
    };

    let db_path = if let Some(explicit) = db_arg {
        explicit
    } else if let Ok(env_db) = std::env::var("OCTOMESH_DB") {
        PathBuf::from(env_db)
    } else if let Some(gdir) = global_dir_used {
        gdir.join("state.db")
    } else {
        PathBuf::from(".octomesh/state.db")
    };

    (config_path, db_path)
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

    let cli = Cli::parse();

    match cli.command {
        Commands::Init { sync_agents, force } => {
            let cfg_path = cli.config.unwrap_or_else(|| PathBuf::from("octomesh.toml"));
            cmd_init(&cfg_path, sync_agents, force)
        }
        Commands::Status => {
            let (cfg_path, db_path) = resolve_paths(cli.config, cli.db);
            cmd_status(&cfg_path, &db_path)
        }
        Commands::Reset { peer } => {
            let (cfg_path, db_path) = resolve_paths(cli.config, cli.db);
            cmd_reset(&cfg_path, &db_path, peer.as_deref())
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
            let queue_timeout = queue_timeout
                .as_deref()
                .map(|value| {
                    value
                        .parse::<u64>()
                        .map_err(|_| MeshError::InvalidOption(queue_timeout_detail()).into())
                })
                .transpose()
                .map_err(invalid_request_exit)?;
            let (cfg_path, db_path) = resolve_paths(cli.config, cli.db);
            let resolved_caller = caller
                .or_else(|| std::env::var("OCTOMESH_DEFAULT_CALLER").ok())
                .unwrap_or_else(|| "human-cli".to_string());
            cmd_ask(
                &cfg_path,
                &db_path,
                RouteRequest {
                    target,
                    prompt,
                    caller: resolved_caller,
                    depth,
                    include_diff,
                    readonly,
                    mode: if mode == "agent" {
                        RequestMode::Agent
                    } else {
                        RequestMode::Quick
                    },
                    working_dir,
                    model,
                    queue_timeout_secs: queue_timeout,
                },
            )
            .await
            .map_err(invalid_request_exit)
        }
        Commands::Job { command } => {
            let (_, db) = resolve_paths(cli.config, cli.db);
            let jobs = Jobs::new(&db.canonicalize().unwrap_or(db));
            let value = match command {
                JobCommand::Status { job_id } => serde_json::to_value(jobs.status(&job_id)?)?,
                JobCommand::Result { job_id } => {
                    let (status, outcome) = jobs.result(&job_id)?;
                    json!({"status": status, "outcome": outcome})
                }
                JobCommand::Cancel { job_id } => serde_json::to_value(jobs.cancel(&job_id)?)?,
            };
            println!("{}", serde_json::to_string_pretty(&value)?);
            Ok(())
        }
        Commands::RunJob { directory } => jobs::run(&directory).await,
        Commands::Send {
            target,
            message,
            author,
            ref_task,
        } => {
            let (cfg_path, db_path) = resolve_paths(cli.config, cli.db);
            cmd_send(&cfg_path, &db_path, &target, &message, author, ref_task)
        }
        Commands::Inbox {
            peer,
            all,
            mark_read,
        } => {
            let (cfg_path, db_path) = resolve_paths(cli.config, cli.db);
            cmd_inbox(&cfg_path, &db_path, peer, all, mark_read)
        }
        Commands::McpServe => {
            let (cfg_path, db_path) = resolve_paths(cli.config, cli.db);
            cmd_mcp_serve(&cfg_path, &db_path).await
        }
        Commands::Workspace { command } => cmd_workspace(command),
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
    let config = MeshConfig::load_from_path(config_path)?;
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

fn cmd_status(config_path: &Path, db_path: &Path) -> Result<()> {
    let config = MeshConfig::load_from_path(config_path)?;
    let board = Blackboard::open(db_path)?;
    let peer_names: Vec<String> = config.peers.keys().cloned().collect();
    board.ensure_peers(&peer_names)?;

    println!("=== Octomesh Status ===");
    println!("Config: {}", config_path.display());
    println!("State DB: {}", db_path.display());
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

fn mesh_router(config_path: &Path, db_path: &Path, cwd: &Path) -> Result<MeshRouter> {
    let config = MeshConfig::load_from_path(config_path)?;
    mesh_router_with(config, config_path, db_path, cwd, None)
}

/// Build the router from a loaded config. `bound` limits how long startup
/// waits for the SQLite lock, including peer registration, and lets a
/// cancellation end the wait; afterwards the default wait applies again.
fn mesh_router_with(
    mut config: MeshConfig,
    config_path: &Path,
    db_path: &Path,
    cwd: &Path,
    bound: Option<octo_core::StartupBound<'_>>,
) -> Result<MeshRouter> {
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
    .or_else(|| config.adapter_runner_dir.as_ref().map(|dir| cwd.join(dir)))
    .unwrap_or_else(|| cwd.to_owned());
    config.adapter_runner_dir = Some(runner_dir.clone());
    let router = MeshRouter::new(config, board, cwd);
    startup_board.restore_lock_wait()?;
    Ok(router
        .with_env_context(min_depth, ancestors)
        .with_callback_env(std::collections::HashMap::from([
            (
                "OCTOMESH_CONFIG".into(),
                config_path.canonicalize()?.to_string_lossy().into_owned(),
            ),
            ("OCTOMESH_DB".into(), db_path.to_string_lossy().into_owned()),
            (
                "OCTOMESH_RUNNER_DIR".into(),
                runner_dir.to_string_lossy().into_owned(),
            ),
            (
                "OCTOMESH_BIN".into(),
                std::env::current_exe()?.to_string_lossy().into_owned(),
            ),
        ])))
}

struct AskRuntime<'a> {
    router: MeshRouter,
    config: &'a Path,
    db: PathBuf,
    cwd: &'a Path,
    jobs: Jobs,
}

#[derive(Serialize)]
#[serde(untagged)]
enum AskResult {
    Quick(RouteResult),
    Agent(jobs::JobStatus),
}

impl<'a> AskRuntime<'a> {
    fn new(config: &'a Path, db: &Path, cwd: &'a Path) -> Result<Self> {
        let router = mesh_router(config, db, cwd)?;
        let db = db.canonicalize()?;
        let jobs = Jobs::new(&db);
        Ok(Self {
            router,
            config,
            db,
            cwd,
            jobs,
        })
    }

    async fn dispatch(&self, mut req: RouteRequest) -> Result<AskResult> {
        if let Some(peer) = env_router_context().1.last() {
            req.caller.clone_from(peer);
        }
        req.readonly |= std::env::var("OCTOMESH_READONLY").as_deref() == Ok("1");
        match req.effective_mode() {
            RequestMode::Quick => Ok(AskResult::Quick(self.router.route(req).await?)),
            RequestMode::Agent => Ok(AskResult::Agent(self.jobs.submit(
                &self.router,
                self.config,
                &self.db,
                self.cwd,
                req,
            )?)),
        }
    }
}

async fn cmd_ask(config_path: &Path, db_path: &Path, req: RouteRequest) -> Result<()> {
    let cwd = std::env::current_dir()?;
    let runtime = AskRuntime::new(config_path, db_path, &cwd)?;
    match runtime.dispatch(req).await? {
        AskResult::Quick(res) => {
            println!(
                "[octo] resolved_peer={} adapter={} task_id={}\n{}",
                res.resolved_peer, res.adapter, res.task_id, res.output
            );
        }
        AskResult::Agent(status) => println!("{}", serde_json::to_string_pretty(&status)?),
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

/// Report a rejected per-request option as `invalid_request` with exit code 2.
/// Other request validation keeps its existing error text and exit status.
fn invalid_request_exit(err: anyhow::Error) -> anyhow::Error {
    if let Some(MeshError::InvalidOption(detail)) = err.downcast_ref::<MeshError>() {
        eprintln!("error: invalid_request: {detail}");
        std::process::exit(2);
    }
    err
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
    let config = MeshConfig::load_from_path(config_path)?;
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
    MeshConfig::load_from_path(config_path)?;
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

async fn cmd_mcp_serve(config_path: &Path, db_path: &Path) -> Result<()> {
    let cwd = std::env::current_dir()?;
    let workspace = active_workspace(&cwd);
    let runtime = AskRuntime::new(config_path, db_path, &cwd)?;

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
                                "readonly": { "type": "boolean", "default": false, "description": "Force quick read-only mode" },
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
                        "project_root": workspace.project_root,
                        "files": workspace.files,
                        "inbox": workspace.inbox,
                    })
                    .to_string(),
                    false,
                )
            } else {
                mcp_text_result(id, "Run octo workspace init in this project".into(), true)
            }
        }
        "mesh_status" => {
            let peers: Vec<_> = router
                .blackboard()
                .list_peer_states()
                .unwrap_or_default()
                .into_iter()
                .map(|state| {
                    let capacity = router.capacity(&state.peer_name);
                    let mut peer = json!(state);
                    peer["max_concurrent"] = json!(capacity);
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
                "max_depth": router.config().max_depth,
                "roles": router.config().roles,
                "peers": peers,
                "recent_handoffs": handoffs,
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
                Err(_) => return mcp_text_result(id, "Invalid depth".into(), true),
            };
            let include_diff = args
                .get("include_diff")
                .and_then(|v| v.as_bool())
                .unwrap_or(false);
            let readonly = match args.get("readonly") {
                None => false,
                Some(value) => match value.as_bool() {
                    Some(value) => value,
                    None => return mcp_text_result(id, "Invalid readonly".into(), true),
                },
            };

            let mode = match args
                .get("mode")
                .map(|v| serde_json::from_value(v.clone()))
                .transpose()
            {
                Ok(mode) => mode.unwrap_or_default(),
                Err(_) => {
                    return mcp_text_result(id, "Invalid mode. Use quick or agent.".into(), true)
                }
            };
            let working_dir = match args.get("working_dir") {
                None => None,
                Some(dir) => match dir.as_str() {
                    Some(dir) => Some(PathBuf::from(dir)),
                    None => return mcp_text_result(id, "Invalid working_dir".into(), true),
                },
            };
            // The schema types both options as non-null, so an explicit null
            // is rejected rather than read as absent.
            let model = match args.get("model") {
                None => None,
                Some(model) => match model.as_str() {
                    Some(model) => Some(model.to_owned()),
                    None => {
                        return mcp_text_result(
                            id,
                            "mesh_ask failed: invalid_request: model must be a string".into(),
                            true,
                        )
                    }
                },
            };
            // Range checks happen in request validation, shared with the CLI.
            let queue_timeout_secs = match args.get("queue_timeout_secs") {
                None => None,
                Some(secs) => match json_integer(secs) {
                    Some(secs) => Some(secs),
                    None => {
                        return mcp_text_result(
                            id,
                            format!(
                                "mesh_ask failed: invalid_request: {}",
                                queue_timeout_detail()
                            ),
                            true,
                        )
                    }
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
                    let body = serde_json::to_string_pretty(&res).unwrap_or_default();
                    mcp_text_result(id, body, false)
                }
                Err(e) => match e.downcast_ref::<MeshError>() {
                    Some(MeshError::InvalidOption(detail)) => mcp_text_result(
                        id,
                        format!("mesh_ask failed: invalid_request: {detail}"),
                        true,
                    ),
                    _ => mcp_text_result(id, format!("mesh_ask failed: {e}"), true),
                },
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
                Err(e) => mcp_text_result(id, format!("{tool_name} failed: {e}"), true),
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
