//! Run one adapter request in a supervised subprocess.

use super::{AgentRun, MeshError, MeshRouter};
use crate::protocol::{AdapterRequest, AdapterResponse};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::process::Command;
use tokio::time::timeout;

impl MeshRouter {
    pub(super) async fn invoke_adapter(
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
