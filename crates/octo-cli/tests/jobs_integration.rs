#![cfg(target_os = "linux")]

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
            .env_remove("OCTOMESH_DEPTH")
            .env_remove("OCTOMESH_READONLY")
            .env_remove("OCTOMESH_CALLER_CHAIN");
        cmd
    }

    fn ask(&self, target: &str, prompt: &str) -> String {
        let output = self
            .command()
            .args([
                "ask",
                target,
                prompt,
                "--mode",
                "agent",
                "--depth",
                "1",
                "--working-dir",
            ])
            .arg(&self.work)
            .output()
            .unwrap();
        decode(output)["job_id"].as_str().unwrap().to_owned()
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
}

fn decode(output: Output) -> Value {
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

fn eventually<T>(mut inspect: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + Duration::from_secs(12);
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
    assert_eq!(result["attempts"][0]["status"], "TIMEOUT");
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
