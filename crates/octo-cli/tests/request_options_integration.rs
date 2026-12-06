#![cfg(target_os = "linux")]
//! Per-request options: model override and queue timeout.

use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::PathBuf;
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::thread::sleep;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const OCTO: &str = env!("CARGO_BIN_EXE_octo");
/// Every subprocess call, MCP frame and job wait fails the test after this.
const DEADLINE: Duration = Duration::from_secs(30);
// The fake adapter echoes the model it receives, records each invocation, can
// hold a peer slot open and fails on request.
const FAKE_ADAPTER: &str = r#"
import json, pathlib, sys, time

req = json.load(sys.stdin)
directory = pathlib.Path(req["working_dir"])
model = req.get("model")
with open(directory / "invocations.log", "a") as log:
    log.write(f"{req['prompt']} {model}\n")
if req["prompt"].startswith("gate-"):
    (directory / (req["prompt"] + ".pid")).write_text("started")
    deadline = time.monotonic() + 20
    while not (directory / (req["prompt"] + ".release")).exists():
        if time.monotonic() > deadline:
            raise RuntimeError("test gate did not open")
        time.sleep(0.02)
once = directory / "once-limited.done"
if req["prompt"] == "account-down":
    print(json.dumps({"status": "AUTH_ERROR", "error_message": "account disabled"}))
elif req["prompt"].startswith("gate-ratelimit"):
    print(json.dumps({"status": "RATE_LIMITED", "error_message": "peer quota reached"}))
elif model == "once-limited" and not once.exists():
    once.write_text("")
    print(json.dumps({"status": "RATE_LIMITED", "error_message": "model quota reached"}))
elif model == "limited-model":
    print(json.dumps({"status": "RATE_LIMITED", "error_message": "model quota reached"}))
elif model and model.startswith("leaky-"):
    # Vendor errors can echo the model name back.
    print(json.dumps({"status": "RATE_LIMITED", "error_message": "quota reached for " + model}))
elif model and model.startswith("authleak-"):
    print(json.dumps({"status": "AUTH_ERROR", "error_message": "no access to " + model}))
else:
    print(json.dumps({"status": "OK", "output": "model=" + str(model)}))
"#;

struct Mesh {
    root: TempDir,
    work: PathBuf,
}

impl Mesh {
    fn new(top_level: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("work");
        fs::create_dir(&work).unwrap();
        let config = format!(
            r#"{top_level}
max_depth = 2
adapter_runner = ["python3", "-c", '''{FAKE_ADAPTER}''']

[roles]
coder = ["primary", "backup"]
[peers.primary]
adapter = "mock"
model = "config-model"
timeout_secs = 30
cooldown_secs = 600
[peers.backup]
adapter = "mock"
timeout_secs = 30
[peers.brief]
adapter = "mock"
timeout_secs = 30
cooldown_secs = 2
[peers.steady]
adapter = "mock"
timeout_secs = 30
cooldown_secs = 5
[peers.pinned]
adapter = "claude"
args = ["--model", "configured"]
agent_args = ["--model=configured"]
[peers.window]
adapter = "dbus"
"#
        );
        fs::write(root.path().join("octomesh.toml"), config).unwrap();
        Self { root, work }
    }

    fn command(&self) -> Command {
        let mut cmd = Command::new(OCTO);
        cmd.current_dir(self.root.path())
            .env_remove("OCTOMESH_DB")
            .env_remove("OCTOMESH_CONFIG")
            .env_remove("OCTOMESH_DEFAULT_CALLER")
            .env_remove("OCTOMESH_DEPTH")
            .env_remove("OCTOMESH_READONLY")
            .env_remove("OCTOMESH_CALLER_CHAIN");
        cmd
    }

    fn ask(&self, target: &str, prompt: &str, extra: &[&str]) -> Output {
        let mut cmd = self.command();
        cmd.args(["ask", target, prompt, "--mode", "agent", "--working-dir"])
            .arg(&self.work)
            .args(extra);
        run(cmd)
    }

    fn submit(&self, target: &str, prompt: &str, extra: &[&str]) -> String {
        decode(self.ask(target, prompt, extra))["job_id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn result(&self, id: &str) -> Value {
        eventually(|| {
            let mut cmd = self.command();
            cmd.args(["job", "result", id]);
            let result = decode(run(cmd));
            (!result["outcome"].is_null()).then_some(result)
        })
    }

    fn events(&self, id: &str) -> Vec<Value> {
        let path = self.root.path().join(".octomesh/state.db.jobs").join(id);
        fs::read_to_string(path.join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn invocations(&self) -> String {
        fs::read_to_string(self.work.join("invocations.log")).unwrap_or_default()
    }

    fn wait_gate(&self, gate: &str) {
        eventually(|| self.work.join(format!("{gate}.pid")).exists().then_some(()));
    }

    fn release(&self, gate: &str) {
        fs::write(self.work.join(format!("{gate}.release")), "").unwrap();
    }
}

/// Run a subprocess, killing it and failing the test after `DEADLINE`.
fn run(mut cmd: Command) -> Output {
    let mut child = cmd
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + DEADLINE;
    while child.try_wait().unwrap().is_none() {
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            panic!("subprocess exceeded {DEADLINE:?}");
        }
        sleep(Duration::from_millis(10));
    }
    child.wait_with_output().unwrap()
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
    let deadline = Instant::now() + DEADLINE;
    loop {
        if let Some(result) = inspect() {
            return result;
        }
        assert!(Instant::now() < deadline, "timed out waiting for job");
        sleep(Duration::from_millis(40));
    }
}

fn output_of(result: &Value) -> &str {
    assert_eq!(result["status"]["state"], "succeeded", "{result}");
    result["outcome"]["result"]["output"].as_str().unwrap()
}

fn error_of(result: &Value) -> &str {
    assert_eq!(result["status"]["state"], "failed", "{result}");
    result["outcome"]["error"].as_str().unwrap()
}

/// A rejected option: exit 2, the `cli-error/1` object with `invalid_request`
/// on stdout, and the detail in both the object and stderr.
fn assert_invalid_request(output: &Output, expected: &str) {
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(stderr.contains(expected), "{stderr}");
    let error: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| {
        panic!(
            "no error object: {}",
            String::from_utf8_lossy(&output.stdout)
        )
    });
    assert_eq!(error["schema_version"], "cli-error/1", "{error}");
    assert_eq!(error["error"]["code"], "invalid_request", "{error}");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains(expected),
        "{error}"
    );
}

/// A model-shaped placeholder built at runtime, so no credential-like literal
/// sits in the source for secret scanners to flag.
fn synthetic_credential(prefix: &str) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("{prefix}{:x}{:x}", nanos, std::process::id())
}

/// Env variable whose name marks it as sensitive. Tests remove it so that a
/// canary can only be masked by the model redaction, not the env redaction.
const SENSITIVE_VAR: &str = "OCTOMESH_TEST_SYNTHETIC_TOKEN";

/// Adapter diagnostics kept in the database: task history and peer health.
fn diagnostics_db_dump(mesh: &Mesh) -> String {
    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    let mut rows = Vec::new();
    for sql in [
        "SELECT coalesce(error_message, '') FROM task_history",
        "SELECT coalesce(last_error, '') FROM peer_health",
    ] {
        let mut stmt = db.prepare(sql).unwrap();
        let values: Vec<String> = stmt
            .query_map([], |r| r.get(0))
            .unwrap()
            .collect::<Result<_, _>>()
            .unwrap();
        rows.extend(values);
    }
    rows.join("\n")
}

fn cooldown_db_dump(mesh: &Mesh) -> String {
    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    let mut stmt = db
        .prepare("SELECT peer_name, model_key, cooldown_until FROM override_cooldowns")
        .unwrap();
    let rows: Vec<String> = stmt
        .query_map([], |r| {
            Ok(format!(
                "{}|{}|{}",
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?
            ))
        })
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    rows.join("\n")
}

#[test]
fn model_override_reaches_adapter_without_reaching_the_event_log() {
    // The 600 s model cooldown outlasts the queue budget, so it fails fast.
    let mesh = Mesh::new("queue_timeout_secs = 60");
    // A pasted credential is a syntactically valid model name. It is in no
    // environment variable, so only the model redaction can mask it.
    let secret = synthetic_credential("leaky-");
    let mut cmd = mesh.command();
    cmd.env_remove(SENSITIVE_VAR)
        .args([
            "ask",
            "primary",
            "hello",
            "--mode",
            "agent",
            "--working-dir",
        ])
        .arg(&mesh.work)
        .args(["--model", &secret]);
    let id = decode(run(cmd))["job_id"].as_str().unwrap().to_owned();
    // The vendor error echoes the model, and the mesh redacts it.
    let result = mesh.result(&id);
    let error = error_of(&result);
    assert!(error.contains("quota reached for ***"), "{result}");
    assert!(!result.to_string().contains(&secret), "{result}");
    let result_file = mesh
        .root
        .path()
        .join(".octomesh/state.db.jobs")
        .join(&id)
        .join("result.json");
    let stored = fs::read_to_string(result_file).unwrap();
    assert!(stored.contains("quota reached for ***"), "{stored}");
    assert!(!stored.contains(&secret), "{stored}");
    let diagnostics = diagnostics_db_dump(&mesh);
    assert!(
        diagnostics.contains("quota reached for ***"),
        "{diagnostics}"
    );
    assert!(!diagnostics.contains(&secret), "{diagnostics}");
    let events = mesh.events(&id);
    let raw = serde_json::to_string(&events).unwrap();
    assert!(!raw.contains(&secret), "{raw}");
    let started = events.iter().find(|e| e["event"] == "started").unwrap();
    assert_eq!(started["model_override"], true, "{raw}");

    // The cooldown row keeps only a digest, yet the same model still cools down.
    let rows = cooldown_db_dump(&mesh);
    assert_eq!(rows.lines().count(), 1, "{rows}");
    assert!(!rows.contains(&secret), "{rows}");
    for file in ["state.db", "state.db-wal"] {
        let bytes = fs::read(mesh.root.path().join(".octomesh").join(file)).unwrap_or_default();
        assert!(
            !bytes.windows(secret.len()).any(|w| w == secret.as_bytes()),
            "raw model found in {file}"
        );
    }
    let again = mesh.submit("primary", "again", &["--model", &secret]);
    assert!(error_of(&mesh.result(&again)).contains("cooldown"));
    assert!(!mesh.invocations().contains("again "));

    let model = synthetic_credential("ok-");
    let id = mesh.submit("primary", "hello", &["--model", &model]);
    assert_eq!(output_of(&mesh.result(&id)), format!("model={model}"));

    // A peer-wide failure keeps its error in peer health, also redacted.
    let auth_secret = synthetic_credential("authleak-");
    let id = mesh.submit("backup", "hello", &["--model", &auth_secret]);
    let result = mesh.result(&id);
    assert!(error_of(&result).contains("no access to ***"), "{result}");
    assert!(!result.to_string().contains(&auth_secret), "{result}");
    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    let last_error: String = db
        .query_row(
            "SELECT last_error FROM peer_health WHERE peer_name = 'backup'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(last_error, "no access to ***");
    let diagnostics = diagnostics_db_dump(&mesh);
    assert!(!diagnostics.contains(&auth_secret), "{diagnostics}");

    let id = mesh.submit("primary", "hello", &[]);
    assert_eq!(output_of(&mesh.result(&id)), "model=config-model");
    let events = mesh.events(&id);
    let started = events.iter().find(|e| e["event"] == "started").unwrap();
    assert_eq!(started["model_override"], false, "{events:?}");
}

#[test]
fn model_override_rejected_for_unsupported_targets_and_bad_names() {
    let mesh = Mesh::new("");
    for (target, model, expected) in [
        ("coder", "test-model-x", "requires a single-peer target"),
        ("primary", "-x", "model must match"),
        ("primary", "a b", "model must match"),
        ("window", "test-model-x", "cannot select a model"),
        ("pinned", "test-model-x", "conflicts with a model flag"),
    ] {
        let output = mesh.ask(target, "hello", &["--model", model]);
        assert_invalid_request(&output, expected);
    }
    for secs in ["0", "86401"] {
        let output = mesh.ask("primary", "hello", &["--queue-timeout", secs]);
        assert_invalid_request(&output, "queue_timeout_secs must be between 1 and 86400");
    }
    // Malformed values get the same contract instead of a Clap usage error.
    for extra in [
        ["--queue-timeout=-1", ""],
        ["--queue-timeout", "-1"],
        ["--queue-timeout", "soon"],
        ["--queue-timeout", "1.5"],
        ["--queue-timeout", "99999999999999999999999"],
    ] {
        let extra: Vec<&str> = extra.into_iter().filter(|arg| !arg.is_empty()).collect();
        let output = mesh.ask("primary", "hello", &extra);
        assert_invalid_request(
            &output,
            "queue_timeout_secs must be an integer between 1 and 86400",
        );
    }
    // Nothing was submitted.
    let jobs = mesh.root.path().join(".octomesh/state.db.jobs");
    assert!(!jobs.exists() || fs::read_dir(jobs).unwrap().next().is_none());
}

#[test]
fn override_model_failure_cools_down_only_that_model() {
    let mesh = Mesh::new("queue_timeout_secs = 60");
    let limited = mesh.submit("primary", "first", &["--model", "limited-model"]);
    assert!(error_of(&mesh.result(&limited)).contains("model quota reached"));

    // The peer's configured model and other overrides still run.
    let id = mesh.submit("primary", "default", &[]);
    assert_eq!(output_of(&mesh.result(&id)), "model=config-model");
    let id = mesh.submit("primary", "other", &["--model", "other-model"]);
    assert_eq!(output_of(&mesh.result(&id)), "model=other-model");

    // The cooled-down model is refused at admission, without an adapter call.
    let id = mesh.submit("primary", "second", &["--model", "limited-model"]);
    let error = error_of(&mesh.result(&id)).to_owned();
    assert!(error.contains("cooldown"), "{error}");
    assert!(
        !mesh.invocations().contains("second "),
        "{}",
        mesh.invocations()
    );

    // An account-wide failure still cools down the whole peer.
    let id = mesh.submit("primary", "account-down", &["--model", "other-model"]);
    assert!(error_of(&mesh.result(&id)).contains("account disabled"));
    let id = mesh.submit("primary", "after-auth", &[]);
    assert!(error_of(&mesh.result(&id)).contains("cooldown"));
    assert!(!mesh.invocations().contains("after-auth"));
}

#[test]
fn queued_request_respects_a_model_cooldown_set_while_it_waited() {
    let mesh = Mesh::new("queue_timeout_secs = 60");
    // The active job holds the only slot, then rate-limits its override model.
    let active = mesh.submit("primary", "gate-active", &["--model", "limited-model"]);
    mesh.wait_gate("gate-active");
    let same = mesh.submit("primary", "queued-same", &["--model", "limited-model"]);
    let other = mesh.submit("primary", "queued-other", &["--model", "other-model"]);
    for id in [&same, &other] {
        eventually(|| {
            let events = mesh.events(id);
            events.iter().any(|e| e["event"] == "queued").then_some(())
        });
    }

    mesh.release("gate-active");
    assert!(error_of(&mesh.result(&active)).contains("model quota reached"));
    let error = error_of(&mesh.result(&same)).to_owned();
    assert!(error.contains("cooldown"), "{error}");
    assert!(
        !mesh.invocations().contains("queued-same "),
        "{}",
        mesh.invocations()
    );
    // Another model on the same peer still proceeds.
    assert_eq!(output_of(&mesh.result(&other)), "model=other-model");
}

#[test]
fn per_request_queue_timeout_overrides_config() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let active = mesh.submit("primary", "gate-active", &[]);
    mesh.wait_gate("gate-active");

    let started = Instant::now();
    let waiting = mesh.submit("primary", "gate-waiting", &["--queue-timeout", "1"]);
    let result = mesh.result(&waiting);
    let elapsed = started.elapsed();
    assert!(error_of(&result).contains("queue timeout"), "{result}");
    assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
    assert!(!mesh.work.join("gate-waiting.pid").exists());

    mesh.release("gate-active");
    assert_eq!(output_of(&mesh.result(&active)), "model=config-model");
}

fn has_event(mesh: &Mesh, id: &str, name: &str) -> bool {
    mesh.events(id).iter().any(|e| e["event"] == name)
}

fn waited_for_cooldown(mesh: &Mesh, id: &str) -> bool {
    mesh.events(id).iter().any(|e| {
        e["event"]
            .as_str()
            .is_some_and(|event| event.starts_with("cooldown_wait until="))
    })
}

#[test]
fn short_peer_cooldown_is_waited_out_within_the_request_budget() {
    // Regression: an override-capable request on the last candidate used to
    // fail at once during a short cooldown instead of waiting it out.
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let down = mesh.submit("brief", "account-down", &[]);
    assert!(error_of(&mesh.result(&down)).contains("account disabled"));

    // A cooldown that outlasts the request's own budget fails fast.
    let started = Instant::now();
    let short = mesh.submit("brief", "short-budget", &["--queue-timeout", "1"]);
    let error = error_of(&mesh.result(&short)).to_owned();
    assert!(error.contains("Peer on cooldown until"), "{error}");
    assert!(started.elapsed() < Duration::from_millis(1500));

    // Within the budget the job waits for the cooldown end and then runs.
    let id = mesh.submit("brief", "after-cooldown", &["--queue-timeout", "10"]);
    assert_eq!(output_of(&mesh.result(&id)), "model=None");
    assert!(waited_for_cooldown(&mesh, &id), "{:?}", mesh.events(&id));
    assert!(!mesh.invocations().contains("short-budget"));
}

#[test]
fn short_model_cooldown_is_waited_out_within_the_request_budget() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let first = mesh.submit("brief", "first", &["--model", "once-limited"]);
    assert!(error_of(&mesh.result(&first)).contains("model quota reached"));
    // Only the model cools down; the peer itself still runs at once.
    let started = Instant::now();
    let id = mesh.submit("brief", "plain", &[]);
    assert_eq!(output_of(&mesh.result(&id)), "model=None");
    assert!(started.elapsed() < Duration::from_millis(1500));

    let id = mesh.submit(
        "brief",
        "second",
        &["--model", "once-limited", "--queue-timeout", "10"],
    );
    assert_eq!(output_of(&mesh.result(&id)), "model=once-limited");
    assert!(waited_for_cooldown(&mesh, &id), "{:?}", mesh.events(&id));
}

#[test]
fn job_waiting_out_a_model_cooldown_does_not_block_the_idle_peer() {
    // Regression: the waiting job's queue ticket counted ahead of later
    // requests, so a default-model job on the idle single-slot peer timed out.
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let first = mesh.submit("steady", "first", &["--model", "once-limited"]);
    assert!(error_of(&mesh.result(&first)).contains("model quota reached"));
    let cooldown_set = Instant::now();

    let cooling = mesh.submit(
        "steady",
        "second",
        &["--model", "once-limited", "--queue-timeout", "15"],
    );
    eventually(|| waited_for_cooldown(&mesh, &cooling).then_some(()));

    let plain = mesh.submit("steady", "plain", &["--queue-timeout", "1"]);
    assert_eq!(output_of(&mesh.result(&plain)), "model=None");
    // It ran before the 5 s model cooldown ended, while the other job waited.
    assert!(
        cooldown_set.elapsed() < Duration::from_secs(5),
        "{:?}",
        cooldown_set.elapsed()
    );
    assert!(
        !mesh.invocations().contains("second "),
        "{}",
        mesh.invocations()
    );
    // The waiting job runs once its model is eligible again.
    assert_eq!(output_of(&mesh.result(&cooling)), "model=once-limited");
}

#[test]
fn queued_override_request_follows_a_raised_live_capacity() {
    // Regression: queued workers kept the capacity they started with.
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let active = mesh.submit("backup", "gate-active", &[]);
    mesh.wait_gate("gate-active");
    let waiting = mesh.submit(
        "backup",
        "gate-second",
        &["--model", "other-model", "--queue-timeout", "20"],
    );
    eventually(|| has_event(&mesh, &waiting, "queued").then_some(()));

    let path = mesh.root.path().join("octomesh.toml");
    let config = fs::read_to_string(&path).unwrap().replace(
        "[peers.backup]\nadapter = \"mock\"\n",
        "[peers.backup]\nadapter = \"mock\"\nmax_concurrent = 2\n",
    );
    let staged = mesh.root.path().join("octomesh.toml.new");
    fs::write(&staged, config).unwrap();
    fs::rename(&staged, &path).unwrap();

    // Admitted while the first job still holds its slot.
    mesh.wait_gate("gate-second");
    mesh.release("gate-second");
    assert_eq!(output_of(&mesh.result(&waiting)), "model=other-model");
    mesh.release("gate-active");
    output_of(&mesh.result(&active));
}

#[test]
fn role_chain_shares_the_request_queue_budget() {
    // Regression: each role candidate used to start a fresh request budget.
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let limited = mesh.submit("primary", "gate-ratelimit", &[]);
    mesh.wait_gate("gate-ratelimit");
    let busy = mesh.submit("backup", "gate-busy", &[]);
    mesh.wait_gate("gate-busy");

    let start = Instant::now();
    let waiting = mesh.submit("coder", "gate-waiting", &["--queue-timeout", "4"]);
    eventually(|| has_event(&mesh, &waiting, "queued").then_some(()));
    // Most of the budget goes to the first candidate, which then cools down
    // for 600 s. The second candidate gets only what is left.
    sleep(Duration::from_millis(2200).saturating_sub(start.elapsed()));
    mesh.release("gate-ratelimit");
    assert!(error_of(&mesh.result(&limited)).contains("peer quota reached"));
    let result = mesh.result(&waiting);
    let elapsed = start.elapsed();
    let error = error_of(&result);
    assert!(error.contains("queue timeout"), "{error}");
    assert!(error.contains("peer 'backup'"), "{error}");
    // A fresh 4 s budget for the backup would end after about 6.2 s.
    assert!(elapsed < Duration::from_millis(5300), "{elapsed:?}");
    assert!(has_event(&mesh, &waiting, "skipped_busy_or_cooldown"));
    assert!(!mesh.work.join("gate-waiting.pid").exists());

    mesh.release("gate-busy");
    output_of(&mesh.result(&busy));
}

fn event_time(events: &[Value], name: &str) -> chrono::DateTime<chrono::Utc> {
    let event = events.iter().find(|e| e["event"] == name).unwrap();
    event["time"].as_str().unwrap().parse().unwrap()
}

#[test]
fn queue_timeout_holds_while_another_process_locks_the_database() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let active = mesh.submit("primary", "gate-active", &[]);
    mesh.wait_gate("gate-active");
    let waiting = mesh.submit("primary", "gate-waiting", &["--queue-timeout", "1"]);
    eventually(|| {
        let events = mesh.events(&waiting);
        events.iter().any(|e| e["event"] == "queued").then_some(())
    });

    // Another process holds the write lock longer than the queue budget.
    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let timed_out = eventually(|| {
        let events = mesh.events(&waiting);
        events
            .iter()
            .any(|e| e["event"] == "queue_timeout")
            .then_some(events)
    });
    let waited = event_time(&timed_out, "queue_timeout") - event_time(&timed_out, "queued");
    db.execute_batch("ROLLBACK").unwrap();
    assert!(
        waited < chrono::Duration::milliseconds(1800),
        "queue timeout fired after {waited:?}"
    );
    assert!(error_of(&mesh.result(&waiting)).contains("queue timeout"));

    mesh.release("gate-active");
    output_of(&mesh.result(&active));
}

#[test]
fn failover_when_busy_does_not_queue_even_with_a_queue_timeout() {
    let mesh = Mesh::new("failover_when_busy = true");
    let active = mesh.submit("primary", "gate-active", &[]);
    mesh.wait_gate("gate-active");

    let started = Instant::now();
    let busy = mesh.submit("primary", "gate-busy", &["--queue-timeout", "60"]);
    let result = mesh.result(&busy);
    assert!(error_of(&result).contains("busy"), "{result}");
    assert!(started.elapsed() < Duration::from_secs(10));
    assert!(!mesh.work.join("gate-busy.pid").exists());

    mesh.release("gate-active");
    output_of(&mesh.result(&active));
}

struct Mcp {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<String>,
}

impl Mcp {
    fn start(mesh: &Mesh) -> Self {
        let mut child = mesh
            .command()
            .arg("mcp-serve")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take();
        let stdout = BufReader::new(child.stdout.take().unwrap());
        let (send, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in stdout.lines() {
                let Ok(line) = line else { break };
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdin,
            lines,
        }
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        writeln!(
            self.stdin.as_mut().unwrap(),
            "{}",
            json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        )
        .unwrap();
        let line = self
            .lines
            .recv_timeout(DEADLINE)
            .expect("MCP server did not answer in time");
        let response: Value = serde_json::from_str(&line).unwrap();
        response["result"].clone()
    }

    fn ask(&mut self, arguments: Value) -> Value {
        self.request(
            "tools/call",
            json!({"name": "mesh_ask", "arguments": arguments}),
        )
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        drop(self.stdin.take());
        let deadline = Instant::now() + Duration::from_secs(5);
        while matches!(self.child.try_wait(), Ok(None)) && Instant::now() < deadline {
            sleep(Duration::from_millis(10));
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn reply_text(reply: &Value) -> &str {
    reply["content"][0]["text"].as_str().unwrap()
}

#[test]
fn mcp_mesh_ask_accepts_model_and_queue_timeout() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let mut mcp = Mcp::start(&mesh);
    let tools = mcp.request("tools/list", json!({}));
    let ask = tools["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|tool| tool["name"] == "mesh_ask")
        .unwrap();
    let schema = &ask["inputSchema"]["properties"];
    assert!(schema["model"].is_object());
    assert_eq!(schema["queue_timeout_secs"]["minimum"], 1);
    assert_eq!(schema["queue_timeout_secs"]["maximum"], 86400);

    let base = json!({
        "target": "primary", "prompt": "hello", "caller": "human", "mode": "agent",
        "working_dir": mesh.work
    });
    let with = |extra: Value| {
        let mut arguments = base.clone();
        for (key, value) in extra.as_object().unwrap() {
            arguments[key] = value.clone();
        }
        arguments
    };
    let reply = mcp.ask(with(json!({"model": "test-model-mcp"})));
    assert_eq!(reply["isError"], false, "{reply}");
    let submitted: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    let id = submitted["job_id"].as_str().unwrap();
    assert_eq!(output_of(&mesh.result(id)), "model=test-model-mcp");

    // The MCP timeout must replace the much longer configured default.
    let reply = mcp.ask(with(json!({"prompt": "gate-active"})));
    let active: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    mesh.wait_gate("gate-active");
    let started = Instant::now();
    let reply = mcp.ask(with(
        json!({"prompt": "gate-waiting", "queue_timeout_secs": 1}),
    ));
    assert_eq!(reply["isError"], false, "{reply}");
    let waiting: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    let result = mesh.result(waiting["job_id"].as_str().unwrap());
    assert!(error_of(&result).contains("after 1s"), "{result}");
    assert!(started.elapsed() < Duration::from_secs(3));
    mesh.release("gate-active");
    output_of(&mesh.result(active["job_id"].as_str().unwrap()));

    for bad in [
        json!({"model": "test-model-x", "target": "coder"}),
        json!({"model": "test-model-x", "target": "pinned"}),
        json!({"model": 7}),
        json!({"model": null}),
        json!({"queue_timeout_secs": null}),
        json!({"queue_timeout_secs": "soon"}),
        json!({"queue_timeout_secs": 1.5}),
        json!({"queue_timeout_secs": -1}),
        json!({"queue_timeout_secs": 0}),
        json!({"queue_timeout_secs": 86401}),
        json!({"queue_timeout_secs": 1e30}),
    ] {
        let reply = mcp.ask(with(bad.clone()));
        assert_eq!(reply["isError"], true, "{bad}: {reply}");
        assert!(
            reply_text(&reply).contains("invalid_request"),
            "{bad}: {reply}"
        );
    }

    // JSON Schema treats 1.0 as an integer.
    let reply = mcp.ask(with(json!({"queue_timeout_secs": 1.0})));
    assert_eq!(reply["isError"], false, "{reply}");
    let submitted: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    output_of(&mesh.result(submitted["job_id"].as_str().unwrap()));
}

#[test]
fn queue_timeout_covers_worker_startup_under_database_contention() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let mut mcp = Mcp::start(&mesh);
    let base = json!({
        "target": "primary", "prompt": "hello", "caller": "human", "mode": "agent",
        "working_dir": mesh.work
    });
    // The server is up and the database exists.
    let reply = mcp.ask(base.clone());
    let warm: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    output_of(&mesh.result(warm["job_id"].as_str().unwrap()));

    // Another process holds the write lock before the worker even starts.
    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let started = Instant::now();
    let mut arguments = base.clone();
    arguments["queue_timeout_secs"] = json!(1);
    let reply = mcp.ask(arguments);
    assert_eq!(reply["isError"], false, "{reply}");
    let submitted: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    let id = submitted["job_id"].as_str().unwrap().to_owned();
    let result_file = mesh
        .root
        .path()
        .join(".octomesh/state.db.jobs")
        .join(&id)
        .join("result.json");
    eventually(|| result_file.exists().then_some(()));
    let elapsed = started.elapsed();
    db.execute_batch("ROLLBACK").unwrap();

    let result = mesh.result(&id);
    assert!(error_of(&result).contains("queue timeout"), "{result}");
    assert!(error_of(&result).contains("after 1s"), "{result}");
    assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
}

#[test]
fn worker_startup_waits_out_a_long_lock_within_the_queue_budget() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let mut mcp = Mcp::start(&mesh);
    let base = json!({
        "target": "primary", "prompt": "hello", "caller": "human", "mode": "agent",
        "working_dir": mesh.work
    });
    let reply = mcp.ask(base.clone());
    let warm: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    output_of(&mesh.result(warm["job_id"].as_str().unwrap()));

    // The lock outlives SQLite's 5 s default wait but ends inside the budget.
    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let started = Instant::now();
    let mut arguments = base;
    arguments["queue_timeout_secs"] = json!(20);
    let reply = mcp.ask(arguments);
    assert_eq!(reply["isError"], false, "{reply}");
    let submitted: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    let id = submitted["job_id"].as_str().unwrap().to_owned();
    sleep(Duration::from_millis(6500).saturating_sub(started.elapsed()));
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(output_of(&mesh.result(&id)), "model=config-model");
}

#[test]
fn queue_timeout_beyond_sqlite_wait_limit_still_runs_the_job() {
    // A valid budget whose milliseconds exceed SQLite's i32 busy timeout.
    let mesh = Mesh::new("queue_timeout_secs = 3000000");
    let id = mesh.submit("primary", "hello", &[]);
    assert_eq!(output_of(&mesh.result(&id)), "model=config-model");
}

#[test]
fn cancelling_during_worker_startup_ends_promptly_while_the_lock_is_held() {
    let mesh = Mesh::new("queue_timeout_secs = 600");
    let mut mcp = Mcp::start(&mesh);
    let base = json!({
        "target": "primary", "prompt": "hello", "caller": "human", "mode": "agent",
        "working_dir": mesh.work
    });
    let reply = mcp.ask(base.clone());
    let warm: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    output_of(&mesh.result(warm["job_id"].as_str().unwrap()));

    let db = rusqlite::Connection::open(mesh.root.path().join(".octomesh/state.db")).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let mut arguments = base;
    arguments["queue_timeout_secs"] = json!(20);
    let reply = mcp.ask(arguments);
    assert_eq!(reply["isError"], false, "{reply}");
    let submitted: Value = serde_json::from_str(reply_text(&reply)).unwrap();
    let id = submitted["job_id"].as_str().unwrap().to_owned();
    // Wait until the worker has consumed its request and is in startup.
    let job_dir = mesh.root.path().join(".octomesh/state.db.jobs").join(&id);
    eventually(|| (!job_dir.join("request.json").exists()).then_some(()));
    sleep(Duration::from_millis(300));

    let cancelled = Instant::now();
    let mut cmd = mesh.command();
    cmd.args(["job", "cancel", &id]);
    decode(run(cmd));
    eventually(|| job_dir.join("result.json").exists().then_some(()));
    let elapsed = cancelled.elapsed();
    let result = mesh.result(&id);
    db.execute_batch("ROLLBACK").unwrap();

    assert_eq!(result["status"]["state"], "cancelled", "{result}");
    assert!(elapsed < Duration::from_secs(3), "took {elapsed:?}");
}

#[test]
fn other_request_errors_use_the_cli_error_contract() {
    // Neither new option is used: the request error keeps its message and is
    // classified by the `cli-error/1` contract (ADR 0002) like any other.
    let mesh = Mesh::new("");
    let missing = mesh.work.join("missing");
    let mut cmd = mesh.command();
    cmd.args([
        "ask",
        "primary",
        "hello",
        "--mode",
        "agent",
        "--working-dir",
    ])
    .arg(&missing);
    let output = run(cmd);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.code(), Some(2), "{stderr}");
    assert!(
        stderr.contains("Invalid agent request: cannot resolve working_dir"),
        "{stderr}"
    );
    let error: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(error["error"]["code"], "invalid_request", "{error}");

    let mut mcp = Mcp::start(&mesh);
    let reply = mcp.ask(json!({
        "target": "primary", "prompt": "hello", "caller": "human", "mode": "agent",
        "working_dir": missing
    }));
    assert_eq!(reply["isError"], true, "{reply}");
    let text = reply_text(&reply);
    assert!(
        text.starts_with(
            "mesh_ask failed: [invalid_request] Invalid agent request: cannot resolve working_dir"
        ),
        "{text}"
    );
}

/// Stub `octo` for the README polling script: fixed submit output and state.
const STUB_OCTO: &str = r#"#!/usr/bin/env bash
case "$1" in
  ask) printf '%s\n' "$STUB_SUBMIT" ;;
  job)
    case "$2" in
      status) printf '{"state":"%s"}\n' "$STUB_STATE" ;;
      result) printf '{"outcome":{"state":"%s"}}\n' "$STUB_STATE" ;;
    esac ;;
esac
"#;

#[test]
fn readme_polling_script_fails_unless_the_job_succeeded() {
    if Command::new("jq").arg("--version").output().is_err() {
        eprintln!("skipping: jq is not installed");
        return;
    }
    let readme = include_str!("../../../README.md");
    let start = readme.find("\nset -euo pipefail\n").unwrap();
    let end = start + readme[start..].find("\n```").unwrap();
    let script = &readme[start..end];

    let dir = tempfile::tempdir().unwrap();
    let stub = dir.path().join("octo");
    fs::write(&stub, STUB_OCTO).unwrap();
    let mut permissions = fs::metadata(&stub).unwrap().permissions();
    std::os::unix::fs::PermissionsExt::set_mode(&mut permissions, 0o755);
    fs::set_permissions(&stub, permissions).unwrap();
    let path = format!(
        "{}:{}",
        dir.path().display(),
        std::env::var("PATH").unwrap_or_default()
    );
    let status = |submit: &str, state: &str| {
        let mut cmd = Command::new("bash");
        cmd.args(["-c", script])
            .env("PATH", &path)
            .env("STUB_SUBMIT", submit)
            .env("STUB_STATE", state);
        run(cmd).status.code()
    };
    assert_eq!(status(r#"{"job_id":"abc"}"#, "succeeded"), Some(0));
    for state in ["failed", "cancelled", "interrupted"] {
        assert_ne!(status(r#"{"job_id":"abc"}"#, state), Some(0), "{state}");
    }
    for submit in [
        r#"{"job_id":""}"#,
        r#"{"job_id":null}"#,
        r#"{"job_id":7}"#,
        "{}",
    ] {
        assert_ne!(status(submit, "succeeded"), Some(0), "{submit}");
    }
}
