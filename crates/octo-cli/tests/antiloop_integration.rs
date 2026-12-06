#![cfg(target_os = "linux")]

//! Anti-loop rules for agent-mode jobs that target a peer with the caller's name.

use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const OCTO: &str = env!("CARGO_BIN_EXE_octo");
const FAKE_ADAPTER: &str = r#"
import json, os, pathlib, subprocess, sys

req = json.load(sys.stdin)
directory = pathlib.Path(req["working_dir"])
data = {key: req[key] for key in ("peer", "prompt", "depth", "caller", "mode")}
data["caller_chain"] = os.environ["OCTOMESH_CALLER_CHAIN"]
data["default_caller"] = os.environ["OCTOMESH_DEFAULT_CALLER"]
if req["prompt"] == "recurse":
    nested = subprocess.run(
        [os.environ["TEST_OCTO"], "ask", req["peer"], "nested", "--mode", "agent",
         "--working-dir", str(directory)],
        cwd=directory, text=True, capture_output=True, timeout=10,
    )
    data["nested"] = {"code": nested.returncode, "stdout": nested.stdout,
                      "stderr": nested.stderr}
print(json.dumps({"status": "OK", "output": json.dumps(data)}))
"#;

struct TestMesh {
    root: TempDir,
    work: PathBuf,
}

impl TestMesh {
    fn new(top_level: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("job-work");
        fs::create_dir(&work).unwrap();
        let config = format!(
            r#"max_depth = 2
agent_timeout_secs = 30
{top_level}
adapter_runner = ["python3", "-c", '''{FAKE_ADAPTER}''']

[roles]
coder = ["primary", "backup"]
[peers.primary]
adapter = "mock"
timeout_secs = 10
[peers.backup]
adapter = "mock"
timeout_secs = 10
"#
        );
        fs::write(root.path().join("octomesh.toml"), config).unwrap();
        Self { root, work }
    }

    /// An `octo` call made from inside a session of the `primary` peer.
    fn command(&self) -> Command {
        let mut cmd = Command::new(OCTO);
        cmd.current_dir(self.root.path())
            .env("TEST_OCTO", OCTO)
            .env("OCTOMESH_DEFAULT_CALLER", "primary")
            .env_remove("OCTOMESH_DB")
            .env_remove("OCTOMESH_CONFIG")
            .env_remove("OCTOMESH_DEPTH")
            .env_remove("OCTOMESH_READONLY")
            .env_remove("OCTOMESH_CALLER_CHAIN");
        cmd
    }

    fn ask_agent(&self, target: &str, prompt: &str) -> Output {
        self.command()
            .args(["ask", target, prompt, "--mode", "agent", "--working-dir"])
            .arg(&self.work)
            .output()
            .unwrap()
    }

    fn result(&self, id: &str) -> Value {
        let deadline = Instant::now() + Duration::from_secs(25);
        loop {
            let result = decode(self.command().args(["job", "result", id]).output().unwrap());
            if !result["outcome"].is_null() {
                return result;
            }
            assert!(Instant::now() < deadline, "timed out waiting for job {id}");
            sleep(Duration::from_millis(40));
        }
    }

    fn jobs_root(&self) -> &Path {
        self.root.path()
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

fn succeeded(mesh: &TestMesh, id: &str) -> (Value, Value) {
    let result = mesh.result(id);
    assert_eq!(result["status"]["state"], "succeeded", "{result}");
    let routed = result["outcome"]["result"].clone();
    let output = serde_json::from_str(routed["output"].as_str().unwrap()).unwrap();
    (routed, output)
}

#[test]
fn self_agent_job_runs_and_child_chain_blocks_recursion() {
    let mesh = TestMesh::new("");
    let id = submitted_job(mesh.ask_agent("primary", "recurse"));
    let (routed, output) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "primary", "{routed}");
    assert_eq!(output["caller"], "primary");
    assert_eq!(output["mode"], "agent");
    assert_eq!(output["caller_chain"], "primary");
    assert_eq!(output["default_caller"], "primary");

    // The child asks for its own name again: the inherited chain refuses it
    // at submit time, before any nested job exists.
    let nested = &output["nested"];
    assert_ne!(nested["code"], 0, "{nested}");
    let stderr = nested["stderr"].as_str().unwrap();
    assert!(
        stderr.contains("peer 'primary' is already in the delegation chain"),
        "{stderr}"
    );
    assert_eq!(nested["stdout"], "");
    let jobs = fs::read_dir(mesh.jobs_root().join(".octomesh/state.db.jobs"))
        .unwrap()
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .count();
    assert_eq!(jobs, 1, "the refused nested call must not create a job");
}

#[test]
fn role_target_can_be_served_by_the_caller_in_agent_mode() {
    let mesh = TestMesh::new("");
    let id = submitted_job(mesh.ask_agent("coder", "work"));
    let (routed, output) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "primary", "{routed}");
    assert_eq!(output["caller_chain"], "primary");
    let attempts = routed["attempts"].as_array().unwrap();
    assert_eq!(attempts.len(), 1, "{routed}");
    assert_eq!(attempts[0]["status"], "OK");
}

#[test]
fn strict_config_keeps_refusing_self_agent_jobs() {
    let mesh = TestMesh::new("allow_self_agent = false");
    let refused = mesh.ask_agent("primary", "work");
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("cannot invoke itself"), "{stderr}");

    // A role still falls through to another peer, as before.
    let id = submitted_job(mesh.ask_agent("coder", "work"));
    let (routed, _) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "backup", "{routed}");
    assert_eq!(routed["attempts"][0]["peer"], "primary");
}

#[test]
fn quick_mode_self_call_is_still_refused() {
    let mesh = TestMesh::new("");
    let refused = mesh
        .command()
        .args(["ask", "primary", "work"])
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(stderr.contains("cannot invoke itself"), "{stderr}");
}
