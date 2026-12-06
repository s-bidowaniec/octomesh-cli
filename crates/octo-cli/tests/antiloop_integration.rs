#![cfg(target_os = "linux")]

//! Anti-loop rules for agent-mode jobs that target a peer with the caller's name.

use serde_json::Value;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const OCTO: &str = env!("CARGO_BIN_EXE_octo");
const FAKE_ADAPTER: &str = r#"
import json, os, pathlib, subprocess, sys, time

req = json.load(sys.stdin)
directory = pathlib.Path(req["working_dir"])
if req["prompt"] == "gate":
    (directory / "gate.started").write_text(req["peer"])
    deadline = time.monotonic() + 20
    while not (directory / "gate.release").exists():
        if time.monotonic() > deadline:
            raise RuntimeError("test gate did not open")
        time.sleep(0.02)
data = {key: req[key] for key in ("peer", "prompt", "depth", "caller", "mode")}
data["caller_chain"] = os.environ["OCTOMESH_CALLER_CHAIN"]
data["caller_chain_json"] = json.loads(os.environ["OCTOMESH_CALLER_CHAIN_JSON"])["chain"]
if req["peer"] == os.environ.get("TEST_FAIL_PEER"):
    print(json.dumps({"status": "AUTH_ERROR", "output": "", "error_message": "down"}))
    sys.exit(0)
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
    caller: String,
}

impl TestMesh {
    fn new(top_level: &str) -> Self {
        Self::with_caller(top_level, "primary")
    }

    /// A mesh whose first peer is named `caller`, with a second peer `backup`,
    /// a role `coder` listing both and a role `solo` listing only `caller`.
    fn with_caller(top_level: &str, caller: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("job-work");
        fs::create_dir(&work).unwrap();
        let quoted = serde_json::to_string(caller).unwrap();
        let config = format!(
            r#"max_depth = 2
agent_timeout_secs = 30
default_cooldown_secs = 300
{top_level}
adapter_runner = ["python3", "-c", '''{FAKE_ADAPTER}''']

[roles]
coder = [{quoted}, "backup"]
solo = [{quoted}]
[peers.{quoted}]
adapter = "mock"
timeout_secs = 10
[peers.backup]
adapter = "mock"
timeout_secs = 10
"#
        );
        fs::write(root.path().join("octomesh.toml"), config).unwrap();
        Self {
            root,
            work,
            caller: caller.to_owned(),
        }
    }

    /// Add `[roles] name = members` to the config.
    fn with_role(self, name: &str, members: &[&str]) -> Self {
        let path = self.root.path().join("octomesh.toml");
        let config = fs::read_to_string(&path).unwrap();
        let line = format!(
            "[roles]\n{} = {}\n",
            serde_json::to_string(name).unwrap(),
            serde_json::to_string(members).unwrap()
        );
        fs::write(&path, config.replacen("[roles]\n", &line, 1)).unwrap();
        self
    }

    /// An `octo` call made from inside a session of the caller's peer.
    fn command(&self) -> Command {
        let mut cmd = Command::new(OCTO);
        cmd.current_dir(self.root.path())
            .env("TEST_OCTO", OCTO)
            .env("OCTOMESH_DEFAULT_CALLER", &self.caller)
            .env_remove("TEST_FAIL_PEER")
            .env_remove("OCTOMESH_CALLER_CHAIN_JSON")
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

    fn job_count(&self) -> usize {
        let Ok(jobs) = fs::read_dir(self.root.path().join(".octomesh/state.db.jobs")) else {
            return 0;
        };
        jobs.filter_map(Result::ok)
            .filter(|entry| entry.path().is_dir())
            .count()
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
    assert_eq!(
        mesh.job_count(),
        1,
        "the refused nested call must not create a job"
    );
}

/// Peer names that the comma-joined legacy chain cannot carry exactly.
#[test]
fn quoted_peer_names_keep_their_recursion_guard() {
    for caller in ["primary,worker", " primary "] {
        let mesh = TestMesh::with_caller("", caller);
        let id = submitted_job(mesh.ask_agent(caller, "recurse"));
        let (routed, output) = succeeded(&mesh, &id);
        assert_eq!(routed["resolved_peer"], caller, "{routed}");
        assert_eq!(output["caller_chain_json"], serde_json::json!([caller]));
        let nested = &output["nested"];
        assert_ne!(nested["code"], 0, "{caller:?}: {nested}");
        let stderr = nested["stderr"].as_str().unwrap();
        assert!(
            stderr.contains(&format!(
                "peer '{caller}' is already in the delegation chain"
            )),
            "{caller:?}: {stderr}"
        );
        assert_eq!(nested["stdout"], "");
        assert_eq!(mesh.job_count(), 1, "{caller:?}: nested job was created");
    }
}

/// `[peers.""]` is a valid peer. A role job started on it must hand the empty
/// name to the child, so the child's callback to that peer is refused at once
/// instead of queueing a second job behind the first.
#[test]
fn role_job_on_the_empty_peer_name_keeps_its_recursion_guard() {
    let mesh = TestMesh::with_caller("", "");
    let id = submitted_job(
        mesh.command()
            .env("OCTOMESH_DEFAULT_CALLER", "human")
            .args([
                "ask",
                "coder",
                "recurse",
                "--mode",
                "agent",
                "--working-dir",
            ])
            .arg(&mesh.work)
            .output()
            .unwrap(),
    );
    let (routed, output) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "", "{routed}");
    assert_eq!(
        output["caller_chain_json"],
        serde_json::json!(["human", ""])
    );
    let nested = &output["nested"];
    assert_ne!(nested["code"], 0, "{nested}");
    let stderr = nested["stderr"].as_str().unwrap();
    assert!(
        stderr.contains("peer '' is already in the delegation chain"),
        "{stderr}"
    );
    assert_eq!(nested["stdout"], "");
    assert_eq!(mesh.job_count(), 1, "the refused nested call created a job");
}

/// A role named "" is a role, not the ancestor `[peers.""]`. A child running on
/// that peer inherits the chain `["human", ""]` and can still reach the role's
/// eligible member, while a direct call to an ancestor peer stays refused
/// before any job exists.
#[test]
fn nested_call_to_an_empty_named_role_uses_its_eligible_peer() {
    let mesh = TestMesh::with_caller("", "").with_role("", &["backup"]);
    let id = submitted_job(
        mesh.command()
            .env("OCTOMESH_DEFAULT_CALLER", "human")
            .args(["ask", "solo", "recurse", "--mode", "agent", "--working-dir"])
            .arg(&mesh.work)
            .output()
            .unwrap(),
    );
    let (routed, output) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "", "{routed}");
    assert_eq!(
        output["caller_chain_json"],
        serde_json::json!(["human", ""])
    );
    let nested = &output["nested"];
    assert_eq!(nested["code"], 0, "{nested}");
    let nested: Value = serde_json::from_str(nested["stdout"].as_str().unwrap()).unwrap();
    let (routed, output) = succeeded(&mesh, nested["job_id"].as_str().unwrap());
    assert_eq!(routed["target"], "", "{routed}");
    assert_eq!(routed["resolved_peer"], "backup", "{routed}");
    assert_eq!(
        output["caller_chain_json"],
        serde_json::json!(["human", "", "backup"])
    );
    assert_eq!(mesh.job_count(), 2);

    // The same inherited chain still refuses a direct call to an ancestor peer
    // at submit time.
    let refused = mesh
        .command()
        .env("OCTOMESH_CALLER_CHAIN", "human,backup")
        .env(
            "OCTOMESH_CALLER_CHAIN_JSON",
            r#"{"v":1,"chain":["human","backup"]}"#,
        )
        .args(["ask", "backup", "check", "--mode", "agent", "--working-dir"])
        .arg(&mesh.work)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("peer 'backup' is already in the delegation chain"),
        "{stderr}"
    );
    assert!(refused.stdout.is_empty());
    assert_eq!(mesh.job_count(), 2, "the refused call created a job");

    // A role whose every member is an ancestor is refused before any job too.
    let refused = mesh
        .command()
        .env("OCTOMESH_CALLER_CHAIN", "human,backup")
        .env(
            "OCTOMESH_CALLER_CHAIN_JSON",
            r#"{"v":1,"chain":["human","backup"]}"#,
        )
        .args(["ask", "", "check", "--mode", "agent", "--working-dir"])
        .arg(&mesh.work)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr);
    assert!(
        stderr.contains("no eligible agent peer in target"),
        "{stderr}"
    );
    assert_eq!(mesh.job_count(), 2, "the refused role call created a job");
}

/// A child of `primary` (chain `[human, primary]`) calls a role named
/// `primary` that lists only `backup`. The role is checked per member, so
/// `backup` serves it in quick and agent mode under every policy.
#[test]
fn nested_call_to_a_named_role_uses_its_eligible_peer() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mesh = TestMesh::new(policy).with_role("primary", &["backup"]);
        let child = || {
            let mut cmd = mesh.command();
            cmd.env("OCTOMESH_DEFAULT_CALLER", "human")
                .env("OCTOMESH_DEPTH", "1")
                .env("OCTOMESH_CALLER_CHAIN", "human,primary")
                .env(
                    "OCTOMESH_CALLER_CHAIN_JSON",
                    r#"{"v":1,"chain":["human","primary"]}"#,
                );
            cmd
        };
        let quick = child().args(["ask", "primary", "work"]).output().unwrap();
        let stdout = String::from_utf8_lossy(&quick.stdout);
        assert!(
            quick.status.success(),
            "{policy:?}: {}",
            String::from_utf8_lossy(&quick.stderr)
        );
        assert!(
            stdout.starts_with("[octo] resolved_peer=backup "),
            "{policy:?}: {stdout}"
        );

        let agent = child()
            .args(["ask", "primary", "work", "--mode", "agent", "--working-dir"])
            .arg(&mesh.work)
            .output()
            .unwrap();
        let (routed, output) = succeeded(&mesh, &submitted_job(agent));
        assert_eq!(routed["resolved_peer"], "backup", "{policy:?}: {routed}");
        assert_eq!(
            output["caller_chain_json"],
            serde_json::json!(["human", "primary", "backup"])
        );
        assert_eq!(mesh.job_count(), 1, "{policy:?}");
    }
}

/// A direct call to the last peer of the chain, which is also the effective
/// caller, reports the ancestor loop in every mode and policy.
#[test]
fn direct_call_to_the_calling_ancestor_reports_the_loop() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mesh = TestMesh::new(policy);
        for mode in ["quick", "agent"] {
            let refused = mesh
                .command()
                .env("OCTOMESH_DEPTH", "1")
                .env(
                    "OCTOMESH_CALLER_CHAIN_JSON",
                    r#"{"v":1,"chain":["human","primary"]}"#,
                )
                .args(["ask", "primary", "work", "--mode", mode, "--working-dir"])
                .arg(&mesh.work)
                .output()
                .unwrap();
            assert!(!refused.status.success(), "{policy:?} {mode}");
            let stderr = String::from_utf8_lossy(&refused.stderr);
            assert!(
                stderr.contains("peer 'primary' is already in the delegation chain"),
                "{policy:?} {mode}: {stderr}"
            );
        }
        assert_eq!(mesh.job_count(), 0, "{policy:?}");
    }
}

/// `--caller ""` names `[peers.""]`. A role that resolves only to that peer is
/// refused before any job exists, unless self-delegation is opted in.
#[test]
fn empty_caller_is_refused_by_a_role_of_only_the_empty_peer() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mesh = TestMesh::with_caller(policy, "");
        let output = mesh
            .command()
            .args(["ask", "solo", "check", "--caller", "", "--mode", "agent"])
            .arg("--working-dir")
            .arg(&mesh.work)
            .output()
            .unwrap();
        if policy.ends_with("true") {
            let id = submitted_job(output);
            let (routed, _) = succeeded(&mesh, &id);
            assert_eq!(routed["resolved_peer"], "", "{routed}");
            assert_eq!(mesh.job_count(), 1);
            continue;
        }
        assert!(!output.status.success(), "{policy:?}");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("no eligible agent peer in target"),
            "{policy:?}: {stderr}"
        );
        assert_eq!(mesh.job_count(), 0, "{policy:?}: a job was created");
    }
}

/// A role named "" is not the empty caller's identity. With a backup it is
/// admitted for `--caller ""`: unset and `false` skip the empty peer and use
/// the backup, and `true` tries the backup first.
#[test]
fn empty_named_role_with_a_backup_serves_the_empty_caller() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mesh = TestMesh::with_caller(policy, "").with_role("", &["", "backup"]);
        let output = mesh
            .command()
            .args(["ask", "", "check", "--caller", "", "--mode", "agent"])
            .arg("--working-dir")
            .arg(&mesh.work)
            .output()
            .unwrap();
        let id = submitted_job(output);
        let (routed, _) = succeeded(&mesh, &id);
        assert_eq!(routed["resolved_peer"], "backup", "{policy:?}: {routed}");
        let attempts = routed["attempts"].as_array().unwrap();
        if policy.ends_with("true") {
            assert_eq!(attempts.len(), 1, "{routed}");
        } else {
            assert_eq!(attempts[0]["peer"], "", "{policy:?}: {routed}");
            assert_eq!(attempts[0]["status"], Value::Null, "{policy:?}: {routed}");
        }
        assert_eq!(mesh.job_count(), 1, "{policy:?}");
    }
}

/// Quick mode runs in the caller's session, so a role skips `[peers.""]` for
/// `--caller ""`. A role of only that peer fails with no candidate left; on
/// main it ran the empty peer.
#[test]
fn quick_role_skips_the_empty_peer_for_the_empty_caller() {
    for policy in ["", "allow_self_agent = false", "allow_self_agent = true"] {
        let mesh = TestMesh::with_caller(policy, "");
        let ask = |role: &str| {
            mesh.command()
                .args(["ask", role, "work", "--caller", ""])
                .output()
                .unwrap()
        };
        let served = ask("coder");
        let stdout = String::from_utf8_lossy(&served.stdout);
        assert!(served.status.success(), "{policy:?}: {stdout}");
        assert!(
            stdout.starts_with("[octo] resolved_peer=backup "),
            "{policy:?}: {stdout}"
        );

        let refused = ask("solo");
        assert!(!refused.status.success(), "{policy:?}");
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(
            stderr.contains("All candidate peers for target 'solo' are unavailable"),
            "{policy:?}: {stderr}"
        );
        assert_eq!(mesh.job_count(), 0, "{policy:?}");
    }
}

#[test]
fn default_config_keeps_role_routing_away_from_the_caller() {
    let mesh = TestMesh::new("");
    let id = submitted_job(mesh.ask_agent("coder", "work"));
    let (routed, output) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "backup", "{routed}");
    assert_eq!(routed["attempts"][0]["peer"], "primary");
    assert_eq!(output["caller_chain"], "primary,backup");

    // With the other peer down, the role fails instead of reaching the caller.
    let id = submitted_job(
        mesh.command()
            .env("TEST_FAIL_PEER", "backup")
            .args(["ask", "coder", "work", "--mode", "agent", "--working-dir"])
            .arg(&mesh.work)
            .output()
            .unwrap(),
    );
    let result = mesh.result(&id);
    assert_eq!(result["status"]["state"], "failed", "{result}");
}

#[test]
fn allowed_self_role_prefers_other_peers_and_falls_back_to_the_caller() {
    let mesh = TestMesh::new("allow_self_agent = true");
    let id = submitted_job(mesh.ask_agent("coder", "work"));
    let (routed, _) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "backup", "{routed}");
    assert_eq!(routed["attempts"].as_array().unwrap().len(), 1, "{routed}");

    // Once the other peer is down, the caller serves the role.
    let id = submitted_job(
        mesh.command()
            .env("TEST_FAIL_PEER", "backup")
            .args(["ask", "coder", "work", "--mode", "agent", "--working-dir"])
            .arg(&mesh.work)
            .output()
            .unwrap(),
    );
    let (routed, output) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "primary", "{routed}");
    assert_eq!(routed["attempts"][0]["peer"], "backup", "{routed}");
    assert_eq!(output["caller_chain"], "primary");

    // While it cools down, the caller is the only eligible peer left.
    let id = submitted_job(mesh.ask_agent("coder", "work"));
    let (routed, _) = succeeded(&mesh, &id);
    assert_eq!(routed["resolved_peer"], "primary", "{routed}");
}

/// The caller's own one-slot peer is busy and listed first in the role. A role
/// job must reach the idle backup at once instead of queueing behind the caller
/// until `queue_timeout_secs` expires.
#[test]
fn busy_caller_first_role_uses_the_idle_backup() {
    for policy in ["", "allow_self_agent = true", "allow_self_agent = false"] {
        let mesh = TestMesh::new(&format!("queue_timeout_secs = 1\n{policy}"));
        let mut gate = mesh.command();
        gate.args(["ask", "primary", "gate", "--mode", "agent"]);
        // A strict config refuses the direct self-call, so another caller holds
        // the slot there.
        if policy.ends_with("false") {
            gate.env("OCTOMESH_DEFAULT_CALLER", "human");
        }
        let held = submitted_job(gate.arg("--working-dir").arg(&mesh.work).output().unwrap());
        let deadline = Instant::now() + Duration::from_secs(10);
        while !mesh.work.join("gate.started").exists() {
            assert!(Instant::now() < deadline, "{policy:?}: gate never started");
            sleep(Duration::from_millis(20));
        }

        let id = submitted_job(mesh.ask_agent("coder", "work"));
        let (routed, _) = succeeded(&mesh, &id);
        assert_eq!(routed["resolved_peer"], "backup", "{policy:?}: {routed}");

        fs::write(mesh.work.join("gate.release"), "").unwrap();
        let (routed, _) = succeeded(&mesh, &held);
        assert_eq!(routed["resolved_peer"], "primary", "{policy:?}: {routed}");
    }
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
