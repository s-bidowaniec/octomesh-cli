#[cfg(unix)]
use crate::{load_config, mesh_router_with};
use anyhow::{bail, Context, Result};
use fs2::FileExt;
use octo_core::db::WORKER_LOCK_FILE;
#[cfg(unix)]
use octo_core::{db::DbError, AgentRun, MeshConfig, MeshError};
use octo_core::{MeshRouter, RouteRequest, RouteResult};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
#[cfg(unix)]
use std::ffi::{OsStr, OsString};
#[cfg(unix)]
use std::fs::DirBuilder;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::fd::AsFd;
#[cfg(unix)]
use std::os::unix::ffi::OsStringExt;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
#[cfg(unix)]
use std::process::Stdio;
#[cfg(unix)]
use std::time::{Duration, Instant};
#[cfg(unix)]
use tokio::process::Command;
use uuid::Uuid;

/// Typed job-lookup failures, mapped to stable CLI error codes in `main`.
#[derive(Debug)]
pub(crate) enum JobError {
    InvalidId(String),
    Unknown { id: String, jobs_root: PathBuf },
}

impl std::fmt::Display for JobError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidId(id) if id.is_empty() => write!(f, "Invalid job id: empty"),
            Self::InvalidId(id) => write!(f, "Invalid job id '{id}'"),
            Self::Unknown { id, jobs_root } => {
                write!(f, "Unknown job id {id} (jobs: {})", jobs_root.display())
            }
        }
    }
}

impl std::error::Error for JobError {}

#[derive(Clone)]
pub(crate) struct Jobs {
    root: PathBuf,
}

#[cfg(unix)]
#[derive(Serialize, Deserialize)]
struct PendingJob {
    /// The selected config path. A path that is not UTF-8 (for example a
    /// symlink alias with a non-UTF-8 name) is written as its raw bytes;
    /// older documents hold it as a JSON string, which still decodes.
    #[serde(with = "native_path")]
    config: PathBuf,
    #[serde(with = "native_path")]
    db: PathBuf,
    #[serde(with = "native_path")]
    cwd: PathBuf,
    request: RouteRequest,
    /// The configuration that admitted the request. The worker routes with
    /// it, so an edit of the config file after submission (or while an MCP
    /// server still serves the previous version) cannot change the peers,
    /// roles, capacities or working-directory rules a job runs under.
    /// Documents written before this field existed fall back to `config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    config_snapshot: Option<MeshConfig>,
    /// The snapshot's resolved `adapter_runner_dir` as raw native bytes. It
    /// can come from an inherited `OCTOMESH_RUNNER_DIR` that is not UTF-8,
    /// which a JSON path cannot hold, so it travels outside the snapshot.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    runner_dir: Option<Vec<u8>>,
}

/// Serde for a native path: a JSON string when it is valid UTF-8 (the only
/// form older documents use), otherwise an array of its raw bytes.
#[cfg(unix)]
mod native_path {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::path::{Path, PathBuf};

    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Encoded {
        Text(String),
        Bytes(Vec<u8>),
    }

    pub(super) fn serialize<S: Serializer>(path: &Path, serializer: S) -> Result<S::Ok, S::Error> {
        match path.to_str() {
            Some(text) => text.serialize(serializer),
            None => path.as_os_str().as_encoded_bytes().serialize(serializer),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<PathBuf, D::Error> {
        Ok(match Encoded::deserialize(deserializer)? {
            Encoded::Text(text) => PathBuf::from(text),
            Encoded::Bytes(bytes) => bytes_to_path(bytes),
        })
    }

    fn bytes_to_path(bytes: Vec<u8>) -> PathBuf {
        use std::os::unix::ffi::OsStringExt;
        PathBuf::from(std::ffi::OsString::from_vec(bytes))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Queued,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    Cancelled,
    Interrupted,
}

impl State {
    fn terminal(self) -> bool {
        matches!(
            self,
            Self::Succeeded | Self::Failed | Self::Cancelled | Self::Interrupted
        )
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct JobStatus {
    job_id: String,
    target: String,
    state: State,
    updated_at: chrono::DateTime<chrono::Utc>,
}

impl JobStatus {
    pub(crate) fn is_terminal(&self) -> bool {
        self.state.terminal()
    }

    pub(crate) fn succeeded(&self) -> bool {
        self.state == State::Succeeded
    }

    fn set_state(&mut self, directory: &Path, state: State) -> Result<()> {
        self.state = state;
        self.updated_at = chrono::Utc::now();
        write_json(directory, "status.json", self)
    }
}

#[derive(Serialize, Deserialize)]
pub(crate) struct JobResult {
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<RouteResult>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn private_file(path: &Path) -> io::Result<File> {
    let mut options = OpenOptions::new();
    #[cfg(unix)]
    options.mode(0o600);
    options.read(true).write(true).create_new(true).open(path)
}

fn write_json(directory: &Path, name: &str, value: &impl Serialize) -> Result<()> {
    let temp = directory.join(format!(".{}", Uuid::new_v4()));
    let result = (|| -> Result<()> {
        let mut file = private_file(&temp)?;
        serde_json::to_writer(&mut file, value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temp, directory.join(name))?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(temp);
    }
    result
}

fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T> {
    Ok(serde_json::from_reader(File::open(path)?)?)
}

impl Jobs {
    pub(crate) fn new(db: &Path) -> Self {
        Self {
            root: Self::root_for(db),
        }
    }

    pub(crate) fn root_for(db: &Path) -> PathBuf {
        let parent = db.parent().unwrap_or_else(|| Path::new("."));
        let state_dir = if parent.ends_with(".octomesh") {
            parent.to_owned()
        } else {
            parent.join(".octomesh")
        };
        let mut name = db.file_name().unwrap_or_default().to_os_string();
        name.push(".jobs");
        state_dir.join(name)
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    /// Whether this store holds a job directory for `id`, without reading it.
    pub(crate) fn contains(&self, id: &str) -> bool {
        Uuid::parse_str(id).is_ok_and(|uuid| self.root.join(uuid.to_string()).is_dir())
    }

    fn directory(&self, id: &str) -> Result<PathBuf> {
        let uuid = Uuid::parse_str(id).map_err(|_| JobError::InvalidId(id.to_owned()))?;
        let directory = self.root.join(uuid.to_string());
        let unknown = || {
            JobError::Unknown {
                id: uuid.to_string(),
                jobs_root: self.root.clone(),
            }
            .into()
        };
        // Only a missing entry means an unknown job; a permission or other
        // I/O error is reported as such instead of `unknown_job`.
        match fs::metadata(&directory) {
            Ok(meta) if meta.is_dir() => Ok(directory),
            Ok(_) => Err(unknown()),
            Err(err)
                if matches!(
                    err.kind(),
                    io::ErrorKind::NotFound | io::ErrorKind::NotADirectory
                ) =>
            {
                Err(unknown())
            }
            Err(err) => Err(anyhow::Error::new(err).context(format!(
                "Could not access job directory {}",
                directory.display()
            ))),
        }
    }

    #[cfg(unix)]
    pub(crate) fn submit(
        &self,
        router: &MeshRouter,
        config: &Path,
        db: &Path,
        cwd: &Path,
        mut request: RouteRequest,
    ) -> Result<JobStatus> {
        request.working_dir = Some(router.validate_request(&request)?);
        // `config` is the absolute selected path and is not resolved here, so
        // a removed or replaced file cannot fail a snapshot-served submission.
        // Symlinks stay unresolved: nested callbacks re-read the path that was
        // selected, never a target it has since been switched away from.
        let mut snapshot = router.config().clone();
        let runner_dir = snapshot
            .adapter_runner_dir
            .take()
            .map(|dir| dir.into_os_string().into_vec());
        let pending = PendingJob {
            // Keep symlink components so the worker's live capacity follows
            // a retargeted config link.
            config: std::path::absolute(config)?,
            db: db.canonicalize()?,
            cwd: cwd.to_owned(),
            request,
            config_snapshot: Some(snapshot),
            runner_dir,
        };
        self.launch(pending, std::env::current_exe()?.as_os_str())
    }

    #[cfg(unix)]
    fn launch(&self, pending: PendingJob, worker: &OsStr) -> Result<JobStatus> {
        DirBuilder::new()
            .mode(0o700)
            .recursive(true)
            .create(&self.root)?;
        let job_id = Uuid::new_v4().to_string();
        let directory = self.root.join(&job_id);
        DirBuilder::new().mode(0o700).create(&directory)?;
        let status = JobStatus {
            job_id,
            target: pending.request.target.clone(),
            state: State::Queued,
            updated_at: chrono::Utc::now(),
        };
        let launch = (|| -> Result<()> {
            let lease = private_file(&directory.join(WORKER_LOCK_FILE))?;
            lease.lock_exclusive()?;
            private_file(&directory.join("events.jsonl"))?;
            write_json(&directory, "status.json", &status)?;
            write_json(&directory, "request.json", &pending)?;
            let mut cmd = Command::new(worker);
            cmd.arg("run-job")
                .arg(&directory)
                .stdin(Stdio::from(lease))
                .stdout(Stdio::null())
                .stderr(Stdio::null());
            // The inherited lock spans the handoff so status can detect a dead
            // worker without tracking or signalling a potentially reused PID.
            unsafe {
                cmd.pre_exec(|| {
                    if libc::setsid() < 0 {
                        return Err(io::Error::last_os_error());
                    }
                    Ok(())
                });
            }
            let child = cmd.spawn().context("Failed to start job worker")?;
            // Tokio reaps dropped children while the MCP server is alive.
            drop(child);
            Ok(())
        })();
        if launch.is_err() {
            let _ = fs::remove_dir_all(&directory);
        }
        launch?;
        Ok(status)
    }

    #[cfg(not(unix))]
    pub(crate) fn submit(
        &self,
        _router: &MeshRouter,
        _config: &Path,
        _db: &Path,
        _cwd: &Path,
        _request: RouteRequest,
    ) -> Result<JobStatus> {
        bail!("Detached agent jobs require a Unix host");
    }

    fn read_status(directory: &Path) -> Result<JobStatus> {
        let mut status: JobStatus = read_json(&directory.join("status.json"))?;
        if !status.state.terminal() {
            let lease = OpenOptions::new()
                .read(true)
                .write(true)
                .open(directory.join(WORKER_LOCK_FILE))?;
            match lease.try_lock_exclusive() {
                Ok(()) => {
                    // The worker may have finished between the read and lock.
                    status = read_json(&directory.join("status.json"))?;
                    if !status.state.terminal() {
                        let _ = fs::remove_file(directory.join("request.json"));
                        let outcome = match fs::read(directory.join("result.json")) {
                            Ok(bytes) => serde_json::from_slice::<JobResult>(&bytes).ok(),
                            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
                            Err(err) => return Err(err.into()),
                        };
                        if !outcome.is_some_and(|outcome| {
                            outcome.result.is_some() != outcome.error.is_some()
                        }) {
                            write_json(
                                directory,
                                "result.json",
                                &JobResult {
                                    result: None,
                                    error: Some(
                                        "Job worker exited before publishing a result".into(),
                                    ),
                                },
                            )?;
                        }
                        status.set_state(directory, State::Interrupted)?;
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    if directory.join("cancel").exists() {
                        status.state = State::Cancelling;
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Ok(status)
    }

    pub(crate) fn status(&self, id: &str) -> Result<JobStatus> {
        Self::read_status(&self.directory(id)?)
    }

    pub(crate) fn result(&self, id: &str) -> Result<(JobStatus, Option<JobResult>)> {
        let directory = self.directory(id)?;
        let status = Self::read_status(&directory)?;
        let result = status
            .state
            .terminal()
            .then(|| read_json(&directory.join("result.json")))
            .transpose()?;
        Ok((status, result))
    }

    pub(crate) fn cancel(&self, id: &str) -> Result<JobStatus> {
        let directory = self.directory(id)?;
        let status = Self::read_status(&directory)?;
        if status.state.terminal() {
            return Ok(status);
        }
        match private_file(&directory.join("cancel")) {
            Ok(_) => {}
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {}
            Err(err) => return Err(err.into()),
        }
        Self::read_status(&directory)
    }
}

#[cfg(unix)]
pub(crate) async fn run(directory: &Path) -> Result<()> {
    // The launcher gives the worker ownership of stdin, which holds the lease.
    let lease = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    let inherited = lease.metadata()?;
    let expected = fs::metadata(directory.join(WORKER_LOCK_FILE))?;
    if (inherited.dev(), inherited.ino()) != (expected.dev(), expected.ino()) {
        bail!("Missing inherited job lease");
    }
    lease.try_lock_exclusive()?;
    run_queued(directory).await
}

#[cfg(unix)]
async fn run_queued(directory: &Path) -> Result<()> {
    let mut status: JobStatus = read_json(&directory.join("status.json"))?;
    if status.state != State::Queued {
        bail!("Job is no longer queued");
    }
    let outcome = execute(directory, &mut status).await;
    let (state, result) = match outcome {
        Ok(result) => (
            State::Succeeded,
            JobResult {
                result: Some(result),
                error: None,
            },
        ),
        Err(err) => {
            let state = if matches!(err.downcast_ref(), Some(MeshError::Cancelled)) {
                State::Cancelled
            } else {
                State::Failed
            };
            (
                state,
                JobResult {
                    result: None,
                    error: Some(err.to_string()),
                },
            )
        }
    };
    write_json(directory, "result.json", &result)?;
    status.set_state(directory, state)
}

#[cfg(not(unix))]
pub(crate) async fn run(_directory: &Path) -> Result<()> {
    bail!("Detached agent jobs require a Unix host");
}

#[cfg(unix)]
async fn execute(directory: &Path, status: &mut JobStatus) -> Result<RouteResult> {
    // The queue budget covers worker startup, including SQLite lock waits.
    let queue_started = Instant::now();
    let path = directory.join("request.json");
    let pending = read_json::<PendingJob>(&path);
    fs::remove_file(path)?;
    if directory.join("cancel").exists() {
        return Err(MeshError::Cancelled.into());
    }
    let pending = pending?;
    // Config errors are reduced to a generic message in the job result:
    // parse errors can contain snippets of the user's config.
    let load_error = || anyhow::anyhow!("Could not load worker configuration or blackboard");
    let config: MeshConfig = match pending.config_snapshot {
        Some(mut config) => {
            if let Some(dir) = pending.runner_dir {
                config.adapter_runner_dir = Some(PathBuf::from(OsString::from_vec(dir)));
            }
            // Every setting comes from the snapshot except `max_concurrent`,
            // which admission keeps reading live from the selected path
            // (`mesh_router_with` sets it as the snapshot's source path).
            config
        }
        None => load_config(&pending.config).map_err(|_| load_error())?,
    };
    let budget_secs = pending.request.queue_timeout(&config);
    // Each startup lock wait is a short slice of what this absolute deadline
    // leaves, and a busy step is retried until it passes or the job is
    // cancelled, so a busy error means the deadline passed.
    let deadline = queue_started.checked_add(Duration::from_secs(budget_secs));
    let cancelled = || directory.join("cancel").exists();
    let bound = deadline.map(|deadline| octo_core::StartupBound {
        deadline,
        cancelled: &cancelled,
    });
    // A snapshot carries the runner dir the submitter resolved (absolute), so
    // the base only matters for requests written without a snapshot.
    let router = mesh_router_with(
        &pending.config,
        config,
        &pending.db,
        &pending.cwd,
        &pending.cwd,
        bound,
    )
    .map_err(|err| match err.downcast_ref::<DbError>() {
        Some(DbError::Cancelled) => MeshError::Cancelled.into(),
        Some(db) if db.is_busy() && deadline.is_some_and(|d| Instant::now() >= d) => {
            MeshError::QueueTimeout {
                peer: pending.request.target.clone(),
                seconds: budget_secs,
            }
            .into()
        }
        _ => load_error(),
    })?;
    let job_id = status.job_id.clone();
    let mut set_running = |running| {
        let state = if running {
            State::Running
        } else {
            State::Queued
        };
        if status.state != state {
            status.set_state(directory, state).map_err(|err| {
                MeshError::Subprocess(format!("Could not publish job status: {err}"))
            })?;
        }
        Ok(())
    };
    Ok(router
        .route_agent(
            pending.request,
            AgentRun {
                job_id: &job_id,
                directory,
                set_running: &mut set_running,
                queue_started: Some(queue_started),
            },
        )
        .await?)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use octo_core::RequestMode;
    use std::os::unix::ffi::OsStrExt;

    fn pending(root: &Path) -> PendingJob {
        PendingJob {
            config: root.join("octomesh.toml"),
            db: root.join("state.db"),
            cwd: root.to_owned(),
            request: RouteRequest {
                target: "peer".into(),
                prompt: "Run the suite".into(),
                caller: "human".into(),
                depth: 1,
                include_diff: false,
                readonly: false,
                mode: RequestMode::Agent,
                working_dir: Some(root.to_owned()),
                model: None,
                queue_timeout_secs: None,
            },
            config_snapshot: None,
            runner_dir: None,
        }
    }

    #[test]
    fn non_utf8_runner_dir_survives_the_worker_handoff() {
        let temp = tempfile::tempdir().unwrap();
        let mut job = pending(temp.path());
        job.config_snapshot = Some(
            MeshConfig::parse("[roles]\nfast = [\"solo\"]\n[peers.solo]\nadapter = \"mock\"\n")
                .unwrap(),
        );
        let raw = b"/tmp/runner-\xff\xfe".to_vec();
        job.runner_dir = Some(raw.clone());
        let text = serde_json::to_vec(&job).expect("a non-UTF-8 runner dir serializes");
        let parsed: PendingJob = serde_json::from_slice(&text).unwrap();
        assert_eq!(parsed.runner_dir.as_deref(), Some(raw.as_slice()));
        assert_eq!(
            PathBuf::from(OsString::from_vec(parsed.runner_dir.unwrap()))
                .as_os_str()
                .as_bytes(),
            raw.as_slice()
        );
    }

    #[test]
    fn non_utf8_pending_paths_survive_and_older_documents_decode() {
        let temp = tempfile::tempdir().unwrap();
        let mut job = pending(temp.path());
        let mut raw = temp.path().as_os_str().as_bytes().to_vec();
        raw.extend_from_slice(b"/al\xffias.toml");
        job.config = PathBuf::from(OsString::from_vec(raw.clone()));
        let text = serde_json::to_vec(&job).expect("a non-UTF-8 config path serializes");
        let parsed: PendingJob = serde_json::from_slice(&text).unwrap();
        assert_eq!(parsed.config.as_os_str().as_bytes(), raw.as_slice());
        assert_eq!(parsed.db, job.db);

        // UTF-8 paths keep the string form older workers and documents use.
        let utf8 = pending(temp.path());
        let value = serde_json::to_value(&utf8).unwrap();
        assert_eq!(value["config"], utf8.config.to_str().unwrap());
        let legacy = serde_json::json!({
            "config": "/w/octomesh.toml",
            "db": "/w/state.db",
            "cwd": "/w",
            "request": value["request"],
        });
        let parsed: PendingJob = serde_json::from_value(legacy).unwrap();
        assert_eq!(parsed.config, Path::new("/w/octomesh.toml"));
        assert_eq!(parsed.cwd, Path::new("/w"));
    }

    #[test]
    fn pending_job_documents_keep_the_admitting_config() {
        let temp = tempfile::tempdir().unwrap();
        let mut job = pending(temp.path());

        // A document written before snapshots existed still parses and
        // falls back to the config path.
        let mut legacy = serde_json::to_value(&job).unwrap();
        assert!(legacy.get("config_snapshot").is_none());
        legacy.as_object_mut().unwrap().remove("config_snapshot");
        let parsed: PendingJob = serde_json::from_value(legacy).unwrap();
        assert!(parsed.config_snapshot.is_none());
        assert_eq!(parsed.config, job.config);

        let config = MeshConfig::parse(
            "[roles]\nfast = [\"solo\"]\n[peers.solo]\nadapter = \"mock\"\nmax_concurrent = 3\n",
        )
        .unwrap();
        job.config_snapshot = Some(config);
        let parsed: PendingJob =
            serde_json::from_value(serde_json::to_value(&job).unwrap()).unwrap();
        let snapshot = parsed.config_snapshot.unwrap();
        assert_eq!(snapshot.roles["fast"], ["solo"]);
        assert_eq!(snapshot.max_concurrent_for_peer("solo"), 3);
    }

    fn stage_job(jobs: &Jobs, pending: &PendingJob, state: State) -> (JobStatus, PathBuf, File) {
        let status = JobStatus {
            job_id: Uuid::new_v4().to_string(),
            target: pending.request.target.clone(),
            state,
            updated_at: chrono::Utc::now(),
        };
        let directory = jobs.root.join(&status.job_id);
        fs::create_dir_all(&directory).unwrap();
        let lease = private_file(&directory.join(WORKER_LOCK_FILE)).unwrap();
        lease.lock_exclusive().unwrap();
        write_json(&directory, "status.json", &status).unwrap();
        write_json(&directory, "request.json", pending).unwrap();
        (status, directory, lease)
    }

    #[test]
    fn interrupted_job_preserves_a_published_result() {
        let temp = tempfile::tempdir().unwrap();
        let pending = pending(temp.path());
        let jobs = Jobs::new(&pending.db);
        for published in [false, true] {
            let (status, directory, lease) = stage_job(&jobs, &pending, State::Running);
            let expected = JobResult {
                result: Some(RouteResult {
                    task_id: status.job_id.clone(),
                    target: "peer".into(),
                    resolved_peer: "peer".into(),
                    adapter: "mock".into(),
                    output: "Completed".into(),
                    attempts: vec![],
                }),
                error: None,
            };
            if published {
                write_json(&directory, "result.json", &expected).unwrap();
            }
            assert!(jobs.result(&status.job_id).unwrap().1.is_none());

            // A subprocess spawned by a parallel test can briefly inherit the
            // descriptor. Release the fixture lock before reading the status.
            FileExt::unlock(&lease).unwrap();
            let (status, result) = jobs.result(&status.job_id).unwrap();
            assert!(status.state == State::Interrupted);
            let result = result.unwrap();
            if published {
                assert_eq!(
                    serde_json::to_value(result).unwrap(),
                    serde_json::to_value(expected).unwrap()
                );
            } else {
                assert_eq!(
                    result.error.as_deref(),
                    Some("Job worker exited before publishing a result")
                );
            }
            assert!(!directory.join("request.json").exists());
            assert!(jobs.status(&status.job_id).unwrap().state == State::Interrupted);
        }
    }

    #[tokio::test]
    async fn cancellation_before_worker_start_skips_execution() {
        let temp = tempfile::tempdir().unwrap();
        let pending = pending(temp.path());
        let jobs = Jobs::new(&pending.db);
        let (status, directory, _lease) = stage_job(&jobs, &pending, State::Queued);

        assert!(jobs.cancel(&status.job_id).unwrap().state == State::Cancelling);
        assert!(jobs.result(&status.job_id).unwrap().1.is_none());
        run_queued(&directory).await.unwrap();

        let (status, result) = jobs.result(&status.job_id).unwrap();
        assert!(status.state == State::Cancelled);
        assert_eq!(
            result.unwrap().error.as_deref(),
            Some("Agent job cancelled")
        );
        assert!(!directory.join("request.json").exists());
        assert!(!pending.db.exists());
    }

    #[tokio::test]
    async fn worker_spawn_failure_removes_job_directory() {
        let temp = tempfile::tempdir().unwrap();
        let pending = pending(temp.path());
        let jobs = Jobs::new(&pending.db);
        let worker = temp.path().join("missing-worker");
        let Err(error) = jobs.launch(pending, worker.as_os_str()) else {
            panic!("launch unexpectedly succeeded");
        };

        assert_eq!(error.to_string(), "Failed to start job worker");
        assert!(fs::read_dir(&jobs.root).unwrap().next().is_none());
    }
}
