#![cfg(target_os = "linux")]

use rusqlite::Connection;
use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::os::unix::fs::{symlink, PermissionsExt};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Output, Stdio};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const OCTO: &str = env!("CARGO_BIN_EXE_octo");
const FAKE_ADAPTER: &str = r#"
import json, os, pathlib, subprocess, sys, time

req = json.load(sys.stdin)
directory = pathlib.Path(req["working_dir"])
status = "OK"
error = None
data = {key: req[key] for key in ("peer", "prompt", "depth", "caller", "mode", "timeout_secs")}
data["caller_chain"] = os.environ["OCTOMESH_CALLER_CHAIN"]
data["directory"] = str(directory)
data["secret_test"] = os.environ["TEST_AGENT_TOKEN"]
if req["prompt"] == "failover" and req["peer"] == "primary":
    status = "RATE_LIMITED"
    error = "quota: " + data["secret_test"]
if req["prompt"] == "retry":
    counter = directory / "retry-count"
    count = int(counter.read_text()) if counter.exists() else 0
    counter.write_text(str(count + 1))
    if count < 2:
        status = "TRANSIENT"
        error = ("HTTP 504 Gateway Timeout", "HTTP 503 overloaded")[count]
if req["prompt"] == "auth":
    status = "AUTH_ERROR"
    error = "HTTP 401 Unauthorized"
if req["prompt"].startswith("gate-"):
    (directory / (req["prompt"] + ".pid")).write_text(f"{os.getppid()} {os.getpid()}")
    deadline = time.monotonic() + 10
    while not (directory / (req["prompt"] + ".release")).exists():
        if time.monotonic() > deadline:
            raise RuntimeError("test gate did not open")
        time.sleep(0.02)
    if req["prompt"] == "gate-abandoned" and req["peer"] == "primary":
        status = "EXEC_ERROR"
    if req["prompt"] == "gate-ratelimit" and req["peer"] == "primary":
        status = "RATE_LIMITED"
        error = "quota exhausted"
if req["prompt"] == "ratelimit-hint":
    status = "RATE_LIMITED"
    error = "quota exhausted. Resets in 4m59s"
if req["prompt"] == "break-event-log":
    job_dir = next((directory.parent / ".octomesh" / "state.db.jobs").iterdir())
    log = job_dir / "events.jsonl"
    log.unlink()
    log.mkdir()
if req["prompt"] in ("block", "hang") and req["peer"] == "primary":
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(120)"])
    (directory / "child.pid").write_text(str(child.pid))
    time.sleep(120)
if req["prompt"] == "delegate":
    for label, target, depth in (("child", "backup", "0"), ("loop", "primary", "0"),
                                 ("too_deep", "backup", "3")):
        nested = subprocess.run(
            [os.environ["TEST_OCTO"], "ask", target, "nested", "--caller", "forged",
             "--depth", depth, "--mode", "agent", "--working-dir", str(directory)],
            cwd=directory, text=True, capture_output=True, timeout=5,
        )
        data[label] = {"code": nested.returncode, "stdout": nested.stdout, "stderr": nested.stderr}
    print(json.dumps({"status": status, "output": json.dumps(data)}))
else:
    print(json.dumps({"status": status, "output": json.dumps(data), "error_message": error}))
"#;

struct TestMesh {
    root: TempDir,
    work: PathBuf,
}

impl TestMesh {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("job-work");
        fs::create_dir(&work).unwrap();
        // A nested invocation must prioritize its inherited mesh over this file.
        fs::write(work.join("octomesh.toml"), "invalid test config").unwrap();
        let blocked = root.path().join("job");
        fs::create_dir(&blocked).unwrap();
        fs::create_dir(blocked.join("sub")).unwrap();
        symlink(blocked.join("sub"), root.path().join("alias")).unwrap();
        symlink(&work, blocked.join("outward")).unwrap();
        let config = format!(
            r#"max_depth = 2
agent_timeout_secs = 40
deny_paths = [{}]
adapter_runner = ["python3", "-c", '''{FAKE_ADAPTER}''']

[roles]
coder = ["primary", "backup"]
[peers.primary]
adapter = "mock"
timeout_secs = 2
[peers.backup]
adapter = "mock"
timeout_secs = 3
agent_timeout_secs = 35
"#,
            json!(blocked)
        );
        fs::write(root.path().join("octomesh.toml"), config).unwrap();
        Self { root, work }
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(OCTO);
        let paths = std::env::var_os("PATH").unwrap_or_default();
        let paths =
            std::iter::once(self.root.path().join("bin")).chain(std::env::split_paths(&paths));
        cmd.current_dir(self.root.path())
            .env("PATH", std::env::join_paths(paths).unwrap())
            .env("TEST_OCTO", OCTO)
            .env("TEST_AGENT_TOKEN", "fake-only-for-redaction")
            .env("TEST_SCOPE_LOG", self.root.path().join("scope.log"))
            .env_remove("OCTOMESH_DB")
            .env_remove("OCTOMESH_CONFIG")
            .env_remove("OCTOMESH_DEFAULT_CALLER")
            .env_remove("OCTOMESH_DEPTH")
            .env_remove("OCTOMESH_READONLY")
            .env_remove("OCTOMESH_CALLER_CHAIN");
        cmd
    }

    fn agent_command(&self, target: &str, prompt: &str) -> Command {
        let mut cmd = self.command();
        cmd.args([
            "ask",
            target,
            prompt,
            "--mode",
            "agent",
            "--depth",
            "1",
            "--working-dir",
        ])
        .arg(&self.work);
        cmd
    }

    fn ask(&self, target: &str, prompt: &str) -> String {
        submitted_job(self.agent_command(target, prompt).output().unwrap())
    }

    fn job(&self, action: &str, id: &str) -> Value {
        decode(self.command().args(["job", action, id]).output().unwrap())
    }

    fn result(&self, id: &str, state: &str) -> Value {
        let result = eventually(|| {
            let result = self.job("result", id);
            (!result["outcome"].is_null()).then_some(result)
        });
        assert_eq!(result["status"]["state"], state, "{result}");
        result
    }

    fn logs(&self, id: &str) -> PathBuf {
        self.root.path().join(".octomesh/state.db.jobs").join(id)
    }

    fn configure(&self, top_level: &str, primary: &str) {
        let file = self.root.path().join("octomesh.toml");
        let config = fs::read_to_string(&file).unwrap();
        let config = config.replace(
            "[peers.primary]\n",
            &format!("[peers.primary]\n{primary}\n"),
        );
        fs::write(file, format!("{top_level}\n{config}")).unwrap();
    }

    fn queued(&self, id: &str) {
        eventually(|| {
            let log = fs::read_to_string(self.logs(id).join("events.jsonl")).ok()?;
            log.contains("\"event\":\"queued\"").then_some(())
        });
        assert_eq!(self.job("status", id)["state"], "queued");
    }

    fn gate_pids(&self, gate: &str) -> (i32, i32) {
        eventually(|| {
            let text = fs::read_to_string(self.work.join(format!("{gate}.pid"))).ok()?;
            let (worker, adapter) = text.split_once(' ')?;
            Some((worker.parse().ok()?, adapter.parse().ok()?))
        })
    }

    fn release(&self, gate: &str) {
        fs::write(self.work.join(format!("{gate}.release")), "").unwrap();
    }
}

fn decode(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn submitted_job(output: Output) -> String {
    decode(output)["job_id"].as_str().unwrap().to_owned()
}

fn eventually<T>(inspect: impl FnMut() -> Option<T>) -> T {
    within(Duration::from_secs(25), inspect)
}

fn within<T>(limit: Duration, mut inspect: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + limit;
    loop {
        if let Some(result) = inspect() {
            return result;
        }
        assert!(Instant::now() < deadline, "timed out waiting for job");
        sleep(Duration::from_millis(40));
    }
}

struct Mcp {
    child: Child,
    stdout: BufReader<ChildStdout>,
}

impl Mcp {
    fn start(mesh: &TestMesh) -> Self {
        let mut child = mesh
            .command()
            .arg("mcp-serve")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self { child, stdout }
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        writeln!(
            self.child.stdin.as_mut().unwrap(),
            "{}",
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        )
        .unwrap();
        let mut line = String::new();
        assert!(self.stdout.read_line(&mut line).unwrap() > 0);
        let response: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(response["id"], 1);
        response["result"].clone()
    }

    fn call(&mut self, name: &str, arguments: Value) -> Value {
        self.request("tools/call", json!({"name": name, "arguments": arguments}))
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        drop(self.child.stdin.take());
        let _ = self.child.wait();
    }
}

fn mcp_text(response: &Value) -> &str {
    response["content"][0]["text"].as_str().unwrap()
}

fn mcp_json(response: &Value) -> Value {
    assert_eq!(response["isError"], false, "{response}");
    serde_json::from_str(mcp_text(response)).unwrap()
}

fn agents_result(result: &Value) -> Value {
    serde_json::from_str(result["outcome"]["result"]["output"].as_str().unwrap()).unwrap()
}

#[test]
fn mcp_agent_job_persists_across_restart_and_fails_over() {
    let mesh = TestMesh::new();
    let mut mcp = Mcp::start(&mesh);
    let tools = mcp.request("tools/list", json!({}));
    for name in ["mesh_job_status", "mesh_job_result", "mesh_job_cancel"] {
        assert!(tools["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|tool| tool["name"] == name));
    }
    let submit = mcp_json(&mcp.call(
        "mesh_ask",
        json!({
            "target": "coder", "prompt": "failover", "caller": "human",
            "mode": "agent", "working_dir": mesh.work
        }),
    ));
    assert_eq!(submit["state"], "queued");
    let id = submit["job_id"].as_str().unwrap();
    drop(mcp);
    let mut restarted = Mcp::start(&mesh);
    let result = eventually(|| {
        let result = mcp_json(&restarted.call("mesh_job_result", json!({"job_id": id})));
        (!result["outcome"].is_null()).then_some(result)
    });
    assert_eq!(result["status"]["state"], "succeeded", "{result}");
    let routed = &result["outcome"]["result"];
    assert_eq!(routed["resolved_peer"], "backup");
    assert_eq!(routed["attempts"][0]["status"], "RATE_LIMITED");
    assert_eq!(routed["task_id"], id);
    assert!(!result.to_string().contains("fake-only-for-redaction"));
    let output = agents_result(&result);
    assert_eq!(output["mode"], "agent");
    assert_eq!(output["caller_chain"], "human,backup");
    assert_eq!(output["timeout_secs"], 35);
    let log = fs::read_to_string(mesh.logs(id).join("events.jsonl")).unwrap();
    assert!(log.contains("RateLimited") && log.contains("backup"));
    assert!(!mesh.logs(id).join("request.json").exists());
    let next = mesh.ask("coder", "another");
    assert_eq!(
        mesh.result(&next, "succeeded")["outcome"]["result"]["attempts"][0]["skipped_cooldown"],
        true
    );
}

#[test]
fn agent_guard_rejects_missing_denied_and_symlink_directories_and_readonly_stays_quick() {
    let mesh = TestMesh::new();
    let mut mcp = Mcp::start(&mesh);
    let args = json!({"target": "backup", "prompt": "test", "caller": "human", "mode": "agent"});
    let missing = mcp.call("mesh_ask", args.clone());
    assert!(mcp_text(&missing).contains("working_dir is required"));
    for dir in ["job/sub", "job/missing", "job/outward", "alias"] {
        let mut args = args.clone();
        args["working_dir"] = json!(dir);
        let rejected = mcp.call("mesh_ask", args);
        assert_eq!(rejected["isError"], true);
        assert!(mcp_text(&rejected).contains("working_dir is denied"));
    }
    let mut review = args;
    review["readonly"] = json!(true);
    // readonly with an explicit agent mode is rejected, never silently quick.
    let rejected = mcp.call("mesh_ask", review.clone());
    assert_eq!(rejected["isError"], true);
    assert!(mcp_text(&rejected).contains("[invalid_request]"));
    review.as_object_mut().unwrap().remove("mode");
    let routed = mcp_json(&mcp.call("mesh_ask", review));
    assert!(routed.get("job_id").is_none());
    let output: Value = serde_json::from_str(routed["output"].as_str().unwrap()).unwrap();
    assert_eq!(output["mode"], "quick");
    assert_eq!(output["timeout_secs"], 3);

    let callback = mesh
        .command()
        .env("OCTOMESH_READONLY", "1")
        .env("OCTOMESH_DEPTH", "1")
        .env("OCTOMESH_CALLER_CHAIN", "human,primary")
        .args(["ask", "backup", "review", "--mode", "agent"])
        .output()
        .unwrap();
    assert!(callback.status.success());
    let stdout = String::from_utf8(callback.stdout).unwrap();
    let payload: Value = serde_json::from_str(stdout.lines().last().unwrap()).unwrap();
    assert_eq!(payload["mode"], "quick");
    assert_eq!(payload["caller"], "primary");
}

#[test]
fn callback_inherits_caller_depth_and_mesh_from_another_directory() {
    let mesh = TestMesh::new();
    let id = mesh.ask("primary", "delegate");
    let parent = agents_result(&mesh.result(&id, "succeeded"));
    assert_eq!(parent["child"]["code"], 0, "{parent}");
    assert_ne!(parent["loop"]["code"], 0);
    assert!(parent["loop"]["stderr"]
        .as_str()
        .unwrap()
        .contains("cannot invoke itself"));
    assert_ne!(parent["too_deep"]["code"], 0);
    assert!(parent["too_deep"]["stderr"]
        .as_str()
        .unwrap()
        .contains("exceeds max_depth"));
    let submit: Value = serde_json::from_str(parent["child"]["stdout"].as_str().unwrap()).unwrap();
    let child = agents_result(&mesh.result(submit["job_id"].as_str().unwrap(), "succeeded"));
    assert_eq!(child["caller"], "primary");
    assert_eq!(child["caller_chain"], "human-cli,primary,backup");
    assert_eq!(child["depth"], 2);
}

fn descendant_pid(work: &Path) -> u32 {
    eventually(|| {
        fs::read_to_string(work.join("child.pid"))
            .ok()?
            .parse()
            .ok()
    })
}

fn assert_process_stopped(pid: u32) {
    eventually(|| match fs::read_to_string(format!("/proc/{pid}/stat")) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Some(()),
        Ok(stat)
            if stat
                .split_once(") ")
                .is_some_and(|(_, fields)| fields.starts_with("Z ")) =>
        {
            Some(())
        }
        _ => None,
    });
}

#[test]
fn cancellation_stops_descendants_releases_peer_and_does_not_fail_over() {
    let mesh = TestMesh::new();
    mesh.configure("failover_when_busy = true", "");
    let id = mesh.ask("coder", "block");
    let pid = descendant_pid(&mesh.work);
    let mut mcp = Mcp::start(&mesh);
    assert_eq!(
        mcp_json(&mcp.call("mesh_job_status", json!({"job_id": id})))["state"],
        "running"
    );
    assert_eq!(mcp.request("ping", json!({})), json!({}));
    let parallel = mesh.ask("coder", "another");
    assert_eq!(
        mesh.result(&parallel, "succeeded")["outcome"]["result"]["resolved_peer"],
        "backup"
    );
    mcp_json(&mcp.call("mesh_job_cancel", json!({"job_id": id})));
    mesh.result(&id, "cancelled");
    assert_process_stopped(pid);
    assert_eq!(mesh.job("cancel", &id)["state"], "cancelled");
    let log = fs::read_to_string(mesh.logs(&id).join("events.jsonl")).unwrap();
    assert!(log.contains("cancelled"));
    assert!(!log.contains("backup"));
    let followup = mesh.ask("primary", "another");
    mesh.result(&followup, "succeeded");
}

#[test]
fn agent_jobs_fill_two_slots_and_queue_in_fifo_order() {
    let mesh = TestMesh::new();
    mesh.configure("", "max_concurrent = 2");
    let first = mesh.ask("primary", "gate-first");
    let second = mesh.ask("primary", "gate-second");
    mesh.gate_pids("gate-first");
    mesh.gate_pids("gate-second");
    assert_eq!(mesh.job("status", &first)["state"], "running");
    assert_eq!(mesh.job("status", &second)["state"], "running");

    let third = mesh.ask("coder", "gate-third");
    mesh.queued(&third);
    let fourth = mesh.ask("coder", "gate-fourth");
    mesh.queued(&fourth);

    let status = mesh.command().arg("status").output().unwrap();
    assert!(status.status.success());
    assert!(String::from_utf8_lossy(&status.stdout).contains("slots=2/2 queued=2"));
    let mut mcp = Mcp::start(&mesh);
    let status = mcp_json(&mcp.call("mesh_status", json!({})));
    let primary = &status["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|peer| peer["peer_name"] == "primary")
        .unwrap();
    assert_eq!(primary["slots_in_use"], 2);
    assert_eq!(primary["max_concurrent"], 2);
    assert_eq!(primary["queue_length"], 2);

    let quick = mesh
        .command()
        .args(["ask", "coder", "quick"])
        .output()
        .unwrap();
    assert!(quick.status.success());
    assert!(String::from_utf8_lossy(&quick.stdout).starts_with("[octo] resolved_peer=backup "));
    mesh.release("gate-first");
    mesh.gate_pids("gate-third");
    assert_eq!(mesh.job("status", &third)["state"], "running");
    assert_eq!(mesh.job("status", &fourth)["state"], "queued");
    mesh.release("gate-third");
    mesh.gate_pids("gate-fourth");
    mesh.release("gate-fourth");
    mesh.release("gate-second");
    for id in [first, second, third, fourth] {
        assert_eq!(
            mesh.result(&id, "succeeded")["outcome"]["result"]["resolved_peer"],
            "primary"
        );
    }
}

#[test]
fn simultaneous_worker_processes_do_not_overbook_peer_slots() {
    let mesh = TestMesh::new();
    mesh.configure("", "max_concurrent = 2");
    assert!(mesh
        .command()
        .arg("status")
        .output()
        .unwrap()
        .status
        .success());

    let gates: Vec<_> = (0..8).map(|i| format!("gate-race-{i}")).collect();
    let submitters: Vec<_> = gates
        .iter()
        .map(|gate| {
            mesh.agent_command("primary", gate)
                .stdout(Stdio::piped())
                .stderr(Stdio::piped())
                .spawn()
                .unwrap()
        })
        .collect();
    let ids: Vec<_> = submitters
        .into_iter()
        .map(|child| submitted_job(child.wait_with_output().unwrap()))
        .collect();

    // Keep adapters blocked until all workers have attempted to take a slot.
    let mut mcp = Mcp::start(&mesh);
    let peer = eventually(|| {
        let status = mcp_json(&mcp.call("mesh_status", json!({})));
        let primary = &status["peers"][1];
        let active = primary["slots_in_use"].as_u64()?;
        let queued = primary["queue_length"].as_u64()?;
        (active + queued == ids.len() as u64).then(|| primary.clone())
    });
    assert_eq!(peer["slots_in_use"], 2);
    assert_eq!(peer["queue_length"], 6);
    for gate in &gates {
        mesh.release(gate);
    }
    for id in &ids {
        mesh.result(id, "succeeded");
    }
}

#[test]
fn queued_job_times_out_without_invoking_any_peer() {
    let mesh = TestMesh::new();
    mesh.configure("queue_timeout_secs = 1", "");
    let active = mesh.ask("primary", "gate-active");
    mesh.gate_pids("gate-active");
    let waiting = mesh.ask("coder", "gate-waiting");
    mesh.queued(&waiting);
    let result = mesh.result(&waiting, "failed");
    assert!(result["outcome"]["error"]
        .as_str()
        .unwrap()
        .contains("queue timeout"));
    assert!(!mesh.work.join("gate-waiting.pid").exists());
    mesh.release("gate-active");
    mesh.result(&active, "succeeded");
}

#[test]
fn cancelling_queued_job_withdraws_it_and_admits_next_job() {
    let mesh = TestMesh::new();
    let active = mesh.ask("primary", "gate-active");
    mesh.gate_pids("gate-active");
    let cancelled = mesh.ask("primary", "gate-cancelled");
    mesh.queued(&cancelled);
    let next = mesh.ask("primary", "gate-next");
    mesh.queued(&next);

    mesh.job("cancel", &cancelled);
    mesh.result(&cancelled, "cancelled");
    assert!(!mesh.work.join("gate-cancelled.pid").exists());
    let status = mesh.command().arg("status").output().unwrap();
    assert!(String::from_utf8_lossy(&status.stdout).contains("slots=1/1 queued=1"));
    mesh.release("gate-active");
    mesh.gate_pids("gate-next");
    mesh.release("gate-next");
    mesh.result(&active, "succeeded");
    mesh.result(&next, "succeeded");
}

#[test]
fn queue_skips_expired_and_killed_heads_in_fifo_order() {
    let mesh = TestMesh::new();
    let active = mesh.ask("backup", "gate-active");
    mesh.gate_pids("gate-active");
    let abandoned = mesh.ask("coder", "gate-abandoned");
    let (worker, _) = mesh.gate_pids("gate-abandoned");
    mesh.release("gate-abandoned");
    mesh.queued(&abandoned);

    let first = mesh.ask("backup", "gate-first");
    mesh.queued(&first);
    let second = mesh.ask("backup", "gate-second");
    mesh.queued(&second);

    let db = Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    db.execute(
        "INSERT INTO peer_queue (ticket, job_id, peer_name, expires_at)
         VALUES (0, 'expired-job', 'backup', 0)",
        [],
    )
    .unwrap();
    assert_eq!(unsafe { libc::kill(worker, libc::SIGKILL) }, 0);
    mesh.release("gate-active");

    // The next live job starts without a status request for the dead job.
    mesh.gate_pids("gate-first");
    assert_eq!(mesh.job("status", &second)["state"], "queued");
    let queued: String = db
        .query_row("SELECT group_concat(job_id) FROM peer_queue", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(queued, second);
    mesh.result(&abandoned, "interrupted");
    mesh.release("gate-first");
    mesh.gate_pids("gate-second");
    mesh.release("gate-second");
    for id in [active, first, second] {
        mesh.result(&id, "succeeded");
    }
}

#[test]
fn migrates_legacy_wal_database_with_a_reader_in_another_process() {
    let mesh = TestMesh::new();
    let state_dir = mesh.root.path().join(".octomesh");
    fs::create_dir(&state_dir).unwrap();
    let mut db = Connection::open(state_dir.join("state.db")).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode = WAL;
         PRAGMA user_version = 1;
         CREATE TABLE peer_health (
             peer_name TEXT PRIMARY KEY, health TEXT NOT NULL, cooldown_until TEXT,
             last_error TEXT, updated_at TEXT NOT NULL
         );
         INSERT INTO peer_health VALUES
             ('primary', 'busy', datetime('now', '+120 seconds'), NULL, datetime('now')),
             ('backup', 'dead', '2099-01-01T00:00:00+00:00', 'auth failed', datetime('now'));",
    )
    .unwrap();
    let reader = db.transaction().unwrap();
    let legacy_health = || {
        reader
            .query_row(
                "SELECT health FROM peer_health WHERE peer_name = 'primary'",
                [],
                |row| row.get::<_, String>(0),
            )
            .unwrap()
    };
    assert_eq!(legacy_health(), "busy");

    let output = mesh.command().arg("status").output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let status = String::from_utf8(output.stdout).unwrap();
    let primary = status
        .lines()
        .find(|line| line.starts_with("  primary "))
        .unwrap();
    assert!(primary.contains("slots=1/1 queued=0"));
    let backup = status
        .lines()
        .find(|line| line.starts_with("  backup "))
        .unwrap();
    assert!(backup.contains("health=dead"));
    assert!(backup.contains("cooldown=until"));
    assert_eq!(legacy_health(), "busy");

    reader.commit().unwrap();
    let version: u32 = db
        .pragma_query_value(None, "user_version", |row| row.get(0))
        .unwrap();
    assert_eq!(version, 2);
    let leases: u32 = db
        .query_row("SELECT count(*) FROM peer_leases", [], |row| row.get(0))
        .unwrap();
    assert_eq!(leases, 1);
}

#[test]
fn killed_worker_slot_recovers_after_lease_expiry() {
    let mesh = TestMesh::new();
    let crashed = mesh.ask("primary", "gate-crashed");
    let (worker, adapter) = mesh.gate_pids("gate-crashed");
    assert_eq!(unsafe { libc::kill(worker, libc::SIGKILL) }, 0);
    assert_eq!(unsafe { libc::kill(adapter, libc::SIGKILL) }, 0);
    mesh.result(&crashed, "interrupted");
    let waiting = mesh.ask("primary", "gate-recovered");
    mesh.queued(&waiting);

    // Advance the persisted lease deadline without waiting for the full cleanup grace.
    let output = Command::new("python3")
        .args(["-c", "import sqlite3, sys\nwith sqlite3.connect(sys.argv[1]) as db:\n    db.execute('UPDATE peer_leases SET expires_at = 0')"])
        .arg(mesh.root.path().join(".octomesh/state.db"))
        .output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    mesh.gate_pids("gate-recovered");
    mesh.release("gate-recovered");
    mesh.result(&waiting, "succeeded");
}

#[test]
fn transient_failures_retry_with_backoff_and_auth_starts_cooldown() {
    let mesh = TestMesh::new();
    let start = Instant::now();
    let retried = mesh.ask("primary", "retry");
    let result = mesh.result(&retried, "succeeded");
    assert!(start.elapsed() >= Duration::from_millis(750));
    let attempts = result["outcome"]["result"]["attempts"].as_array().unwrap();
    assert_eq!(
        attempts
            .iter()
            .map(|a| a["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["TRANSIENT", "TRANSIENT", "OK"]
    );
    let mut mcp = Mcp::start(&mesh);
    let status = mcp_json(&mcp.call("mesh_status", json!({})));
    assert_eq!(status["peers"][1]["peer_name"], "primary");
    assert!(status["peers"][1]["cooldown_until"].is_null());

    let auth = mesh.ask("coder", "auth");
    let result = mesh.result(&auth, "failed");
    assert!(result["outcome"]["error"]
        .as_str()
        .unwrap()
        .contains("AuthError"));
    let status = mcp_json(&mcp.call("mesh_status", json!({})));
    assert_eq!(status["peers"][1]["health"], "dead");
    assert!(status["peers"][1]["cooldown_until"].is_string());
}

#[test]
fn event_log_failure_keeps_successful_result() {
    let mesh = TestMesh::new();
    let id = mesh.ask("primary", "break-event-log");
    let output = agents_result(&mesh.result(&id, "succeeded"));
    assert_eq!(output["peer"], "primary");
    assert!(mesh.logs(&id).join("events.jsonl").is_dir());
}

#[test]
fn supervisor_times_out_a_hung_runner_and_then_fails_over() {
    let mesh = TestMesh::new();
    let file = mesh.root.path().join("octomesh.toml");
    let config = fs::read_to_string(&file)
        .unwrap()
        .replace("agent_timeout_secs = 40", "agent_timeout_secs = 1");
    fs::write(file, config).unwrap();
    let id = mesh.ask("coder", "hang");
    let pid = descendant_pid(&mesh.work);
    let result = mesh.result(&id, "succeeded");
    assert_process_stopped(pid);
    let result = &result["outcome"]["result"];
    assert_eq!(result["resolved_peer"], "backup");
    let attempts = result["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0]["status"], "TIMEOUT");
    assert_eq!(attempts[1]["status"], "OK");
    // A slow agent run is not a quota signal, so the peer stays available.
    let mut mcp = Mcp::start(&mesh);
    let status = mcp_json(&mcp.call("mesh_status", json!({})));
    assert_eq!(status["peers"][1]["peer_name"], "primary");
    assert_eq!(status["peers"][1]["health"], "ready");
    assert!(status["peers"][1]["cooldown_until"].is_null());
    let next = mesh.ask("coder", "after-timeout");
    let result = mesh.result(&next, "succeeded");
    assert_eq!(result["outcome"]["result"]["resolved_peer"], "primary");
}

#[test]
fn configured_memory_limit_wraps_and_stops_a_user_scope() {
    let mesh = TestMesh::new();
    let file = mesh.root.path().join("octomesh.toml");
    let config = fs::read_to_string(&file).unwrap();
    fs::write(file, format!("agent_memory_max = \"768M\"\n{config}")).unwrap();
    let bin = mesh.root.path().join("bin");
    fs::create_dir(&bin).unwrap();
    for (name, body) in [
        (
            "systemd-run",
            "while [ \"$1\" != -- ]; do shift; done\nshift\nexec \"$@\"\n",
        ),
        ("systemctl", ""),
    ] {
        let path = bin.join(name);
        fs::write(
            &path,
            format!("#!/bin/sh\nprintf '%s\\n' \"$*\" >> \"$TEST_SCOPE_LOG\"\n{body}"),
        )
        .unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }

    let id = mesh.ask("primary", "scope");
    mesh.result(&id, "succeeded");
    let log = fs::read_to_string(mesh.root.path().join("scope.log")).unwrap();
    let unit = format!("octomesh-{id}-0.scope");
    assert!(log.contains(&format!(
        "--user --scope --quiet --collect --unit {unit} -p MemoryMax=768M --"
    )));
    assert!(log.contains(&format!("--user stop {unit}")));
}

fn set_config(mesh: &TestMesh, from: &str, to: &str) {
    let file = mesh.root.path().join("octomesh.toml");
    let config = fs::read_to_string(&file).unwrap();
    assert!(config.contains(from), "{config}");
    fs::write(file, config.replace(from, to)).unwrap();
}

fn status_line(mesh: &TestMesh, peer: &str) -> String {
    let output = mesh.command().arg("status").output().unwrap();
    assert!(output.status.success());
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find(|line| line.starts_with(&format!("  {peer} ")))
        .unwrap()
        .to_owned()
}

#[test]
fn raising_max_concurrent_admits_queued_jobs_without_release() {
    let mesh = TestMesh::new();
    mesh.configure("", "max_concurrent = 1");
    let gates = ["gate-live-1", "gate-live-2", "gate-live-3"];
    let first = mesh.ask("primary", gates[0]);
    mesh.gate_pids(gates[0]);
    let second = mesh.ask("primary", gates[1]);
    mesh.queued(&second);
    let third = mesh.ask("primary", gates[2]);
    mesh.queued(&third);

    // Running workers pick up the new capacity without any slot being released.
    set_config(&mesh, "max_concurrent = 1", "max_concurrent = 3");
    for gate in &gates[1..] {
        within(Duration::from_secs(6), || {
            mesh.work.join(format!("{gate}.pid")).exists().then_some(())
        });
    }
    for id in [&first, &second, &third] {
        assert_eq!(mesh.job("status", id)["state"], "running");
    }
    assert!(status_line(&mesh, "primary").contains("slots=3/3 queued=0"));
    for gate in gates {
        mesh.release(gate);
    }
    for id in [first, second, third] {
        mesh.result(&id, "succeeded");
    }
}

#[test]
fn queued_job_waits_through_short_cooldown() {
    let mesh = TestMesh::new();
    mesh.configure("", "cooldown_secs = 2");
    let limited = mesh.ask("primary", "gate-ratelimit");
    mesh.gate_pids("gate-ratelimit");
    let waiting = mesh.ask("primary", "after-cooldown");
    mesh.queued(&waiting);
    mesh.release("gate-ratelimit");
    mesh.result(&limited, "failed");
    let result = mesh.result(&waiting, "succeeded");
    assert_eq!(result["outcome"]["result"]["resolved_peer"], "primary");
    let log = fs::read_to_string(mesh.logs(&waiting).join("events.jsonl")).unwrap();
    assert!(log.contains("cooldown_wait until="), "{log}");
}

#[test]
fn cooldown_past_queue_deadline_fails_fast_with_until() {
    let mesh = TestMesh::new();
    mesh.configure("queue_timeout_secs = 5", "cooldown_secs = 3600");
    let limited = mesh.ask("primary", "gate-ratelimit");
    mesh.gate_pids("gate-ratelimit");
    let waiting = mesh.ask("primary", "after-cooldown");
    mesh.queued(&waiting);
    let start = Instant::now();
    mesh.release("gate-ratelimit");
    mesh.result(&limited, "failed");
    let result = mesh.result(&waiting, "failed");
    assert!(start.elapsed() < Duration::from_secs(2), "{result}");
    let error = result["outcome"]["error"].as_str().unwrap();
    assert!(error.contains("cooldown until"), "{error}");
    assert!(error.contains("(rate_limited)"), "{error}");
    // The stored error belongs to the other job and is not disclosed.
    assert!(!error.contains("quota exhausted"), "{error}");
}

#[test]
fn cooldown_skip_does_not_disclose_another_jobs_error() {
    const MARKER: &str = "seeded-marker-7f3a /private/path prompt excerpt";
    let mesh = TestMesh::new();
    let status = mesh.command().arg("status").output().unwrap();
    assert!(status.status.success());
    Connection::open(mesh.root.path().join(".octomesh/state.db"))
        .unwrap()
        .execute(
            "UPDATE peer_health SET health = 'rate_limited', last_error = ?1,
                 cooldown_until = strftime('%Y-%m-%dT%H:%M:%S+00:00', 'now', '+2 hours')
             WHERE peer_name = 'primary'",
            [MARKER],
        )
        .unwrap();

    // A quick request skips the cooled-down peer and fails over; its result
    // and its tracing output on stderr must not carry the stored error.
    let quick = mesh
        .command()
        .env("RUST_LOG", "debug")
        .args(["ask", "coder", "hello"])
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&quick.stdout);
    let stderr = String::from_utf8_lossy(&quick.stderr);
    assert!(quick.status.success(), "{stderr}");
    assert!(stdout.contains("resolved_peer=backup"), "{stdout}");
    assert!(stderr.contains("Skipping peer"), "{stderr}");
    assert!(stderr.contains("(rate_limited)"), "{stderr}");
    for text in [&stdout, &stderr] {
        assert!(!text.contains("seeded-marker"), "{text}");
    }

    // A detached job that fails fast on the cooldown does not carry it either.
    let job = mesh.ask("primary", "after-cooldown");
    let result = mesh.result(&job, "failed");
    let error = result["outcome"]["error"].as_str().unwrap();
    assert!(error.contains("(rate_limited)"), "{error}");
    assert!(!result.to_string().contains("seeded-marker"), "{result}");
    let log = fs::read_to_string(mesh.logs(&job).join("events.jsonl")).unwrap();
    assert!(!log.contains("seeded-marker"), "{log}");

    // Shared MCP status keeps the key but never returns the stored error.
    let mut mcp = Mcp::start(&mesh);
    let response = mcp.call("mesh_status", json!({}));
    assert!(!mcp_text(&response).contains("seeded-marker"), "{response}");
    let status = mcp_json(&response);
    let primary = &status["peers"][1];
    assert_eq!(primary["peer_name"], "primary");
    assert_eq!(primary["health"], "rate_limited");
    assert!(primary["cooldown_until"].is_string(), "{primary}");
    assert!(primary.as_object().unwrap().contains_key("last_error"));
    assert!(primary["last_error"].is_null(), "{primary}");
}

#[test]
fn lowering_max_concurrent_through_a_symlink_holds_queued_jobs() {
    let mesh = TestMesh::new();
    let link = mesh.root.path().join("octomesh.toml");
    let base = fs::read_to_string(&link).unwrap();
    let configs = mesh.root.path().join("configs");
    fs::create_dir(&configs).unwrap();
    for cap in [1, 2] {
        let config = base.replace(
            "[peers.primary]\n",
            &format!("[peers.primary]\nmax_concurrent = {cap}\n"),
        );
        fs::write(configs.join(format!("cap{cap}.toml")), config).unwrap();
    }
    fs::remove_file(&link).unwrap();
    symlink(configs.join("cap2.toml"), &link).unwrap();

    let gates = ["gate-low-1", "gate-low-2", "gate-low-3"];
    let first = mesh.ask("primary", gates[0]);
    mesh.gate_pids(gates[0]);
    let second = mesh.ask("primary", gates[1]);
    mesh.gate_pids(gates[1]);
    let third = mesh.ask("primary", gates[2]);
    mesh.queued(&third);

    // Retarget the link atomically; the old target is left unchanged.
    let staged = mesh.root.path().join("staged-link");
    symlink(configs.join("cap1.toml"), &staged).unwrap();
    fs::rename(&staged, &link).unwrap();
    mesh.release(gates[0]);
    mesh.result(&first, "succeeded");
    // One slot is still occupied, so the lowered limit of 1 is full.
    sleep(Duration::from_millis(2500));
    assert!(!mesh.work.join(format!("{}.pid", gates[2])).exists());
    assert_eq!(mesh.job("status", &third)["state"], "queued");
    let line = status_line(&mesh, "primary");
    assert!(line.contains("slots=1/1 queued=1"), "{line}");

    mesh.release(gates[1]);
    mesh.result(&second, "succeeded");
    mesh.gate_pids(gates[2]);
    mesh.release(gates[2]);
    mesh.result(&third, "succeeded");
}

#[test]
fn repeated_agent_timeouts_cool_down_peer_for_its_configured_time() {
    let mesh = TestMesh::new();
    set_config(&mesh, "agent_timeout_secs = 40", "agent_timeout_secs = 1");
    mesh.configure("", "max_concurrent = 3\ncooldown_secs = 120");
    let hung: Vec<_> = (0..3).map(|_| mesh.ask("primary", "hang")).collect();
    for id in &hung {
        let result = mesh.result(id, "failed");
        assert!(
            result["outcome"]["error"]
                .as_str()
                .unwrap()
                .contains("Timeout"),
            "{result}"
        );
    }
    // The third consecutive timeout starts the configured cooldown; it is
    // bounded by cooldown_secs and not extended.
    let line = status_line(&mesh, "primary");
    assert!(line.contains("health=rate_limited"), "{line}");
    let until = line
        .split("cooldown=until ")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no cooldown in {line}"));
    let until = chrono::DateTime::parse_from_rfc3339(until).unwrap();
    let remaining = (until.with_timezone(&chrono::Utc) - chrono::Utc::now()).num_seconds();
    assert!((100..=120).contains(&remaining), "{line}");
    // A role request skips the hanging peer while it cools down.
    let next = mesh.ask("coder", "after-timeouts");
    let result = mesh.result(&next, "succeeded");
    assert_eq!(result["outcome"]["result"]["resolved_peer"], "backup");
    assert_eq!(
        result["outcome"]["result"]["attempts"][0]["skipped_cooldown"],
        true
    );
}

#[test]
fn agent_timeout_does_not_cool_down_peer() {
    let mesh = TestMesh::new();
    set_config(&mesh, "agent_timeout_secs = 40", "agent_timeout_secs = 1");
    let hung = mesh.ask("primary", "hang");
    let pid = descendant_pid(&mesh.work);
    let result = mesh.result(&hung, "failed");
    assert_process_stopped(pid);
    assert!(result["outcome"]["error"]
        .as_str()
        .unwrap()
        .contains("Timeout"));
    let line = status_line(&mesh, "primary");
    assert!(line.contains("health=ready"), "{line}");
    assert!(line.contains("cooldown=-"), "{line}");
    let start = Instant::now();
    let next = mesh.ask("primary", "after-timeout");
    let result = mesh.result(&next, "succeeded");
    assert!(start.elapsed() < Duration::from_secs(5));
    let attempts = result["outcome"]["result"]["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0]["status"], "OK");
}

#[test]
fn rate_limit_reset_hint_extends_cooldown() {
    let mesh = TestMesh::new();
    mesh.configure("", "cooldown_secs = 180");
    let id = mesh.ask("primary", "ratelimit-hint");
    mesh.result(&id, "failed");
    let line = status_line(&mesh, "primary");
    let until = line
        .split("cooldown=until ")
        .nth(1)
        .and_then(|rest| rest.split_whitespace().next())
        .unwrap_or_else(|| panic!("no cooldown in {line}"));
    let until = chrono::DateTime::parse_from_rfc3339(until).unwrap();
    let remaining = (until.with_timezone(&chrono::Utc) - chrono::Utc::now()).num_seconds();
    assert!((285..=300).contains(&remaining), "{line}");
}

#[test]
fn role_chain_queue_deadline_is_per_job() {
    let mesh = TestMesh::new();
    mesh.configure("queue_timeout_secs = 4", "cooldown_secs = 3600");
    let limited = mesh.ask("primary", "gate-ratelimit");
    mesh.gate_pids("gate-ratelimit");
    let busy = mesh.ask("backup", "gate-busy");
    mesh.gate_pids("gate-busy");

    let start = Instant::now();
    let waiting = mesh.ask("coder", "gate-waiting");
    mesh.queued(&waiting);
    // The first candidate goes on a long cooldown about a second into the
    // queue wait, leaving the poll (at most ~1.25 s apart) ample time to see
    // it. The second candidate gets only the rest of the job's queue budget.
    sleep(Duration::from_millis(1000).saturating_sub(start.elapsed()));
    mesh.release("gate-ratelimit");
    mesh.result(&limited, "failed");
    let result = mesh.result(&waiting, "failed");
    let elapsed = start.elapsed();
    assert!(
        elapsed < Duration::from_millis(5500),
        "{elapsed:?} {result}"
    );
    let error = result["outcome"]["error"].as_str().unwrap();
    assert!(error.contains("queue timeout"), "{error}");
    assert!(error.contains("peer 'backup'"), "{error}");
    let log = fs::read_to_string(mesh.logs(&waiting).join("events.jsonl")).unwrap();
    let events: Vec<(String, String)> = log
        .lines()
        .map(|line| {
            let event: Value = serde_json::from_str(line).unwrap();
            (
                event["peer"].as_str().unwrap().to_owned(),
                event["event"].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    let has = |peer: &str, name: &str| events.iter().any(|(p, e)| p == peer && e == name);
    assert!(has("primary", "skipped_busy_or_cooldown"), "{log}");
    assert!(has("backup", "queued"), "{log}");
    assert!(has("backup", "queue_timeout"), "{log}");
    assert!(!mesh.work.join("gate-waiting.pid").exists());
    mesh.release("gate-busy");
    mesh.result(&limited, "failed");
    mesh.result(&busy, "succeeded");
}
