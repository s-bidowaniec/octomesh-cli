#[cfg(unix)]
use crate::mesh_router_with;
use anyhow::{bail, Context, Result};
use fs2::FileExt;
use octo_core::db::WORKER_LOCK_FILE;
#[cfg(unix)]
use octo_core::{db::DbError, AgentRun, MeshConfig, MeshError};
use octo_core::{MeshRouter, RouteRequest, RouteResult};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
#[cfg(unix)]
use std::ffi::OsStr;
#[cfg(unix)]
use std::fs::DirBuilder;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Write};
#[cfg(unix)]
use std::os::fd::AsFd;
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

#[derive(Clone)]
pub(crate) struct Jobs {
    root: PathBuf,
}

#[cfg(unix)]
#[derive(Serialize, Deserialize)]
struct PendingJob {
    config: PathBuf,
    db: PathBuf,
    cwd: PathBuf,
    request: RouteRequest,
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

    fn directory(&self, id: &str) -> Result<PathBuf> {
        let uuid = Uuid::parse_str(id).context("Invalid job id")?;
        let directory = self.root.join(uuid.to_string());
        if !directory.is_dir() {
            bail!("Unknown job id {uuid}");
        }
        Ok(directory)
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
        let pending = PendingJob {
            // Keep symlink components so the worker's live capacity follows
            // a retargeted config link.
            config: std::path::absolute(config)?,
            db: db.canonicalize()?,
            cwd: cwd.to_owned(),
            request,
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
    // Config parse errors can contain snippets of the user's config.
    let load_error = || anyhow::anyhow!("Could not load worker configuration or blackboard");
    let config = MeshConfig::load_from_path(&pending.config).map_err(|_| load_error())?;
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
    let router = mesh_router_with(config, &pending.config, &pending.db, &pending.cwd, bound)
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
        }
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
