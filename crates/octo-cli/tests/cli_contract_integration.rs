#![cfg(target_os = "linux")]
//! Machine-readable CLI contract: error JSON, exit codes, `job wait`, and
//! config/DB resolution. This file keeps its own minimal harness on purpose.

use serde_json::{json, Value};
use std::fs;
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdin, Command, Output, Stdio};
use std::sync::mpsc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const OCTO: &str = env!("CARGO_BIN_EXE_octo");
const ADAPTER: &str = r#"
import json, pathlib, sys, time
req = json.load(sys.stdin)
prompt = req["prompt"]
if prompt == "gate":
    gate = pathlib.Path(req["working_dir"]) / "gate.release"
    deadline = time.monotonic() + 20
    while not gate.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
if prompt == "callback":
    import os, subprocess
    wd = pathlib.Path(req["working_dir"])
    go = wd / "callback.go"
    deadline = time.monotonic() + 20
    while not go.exists() and time.monotonic() < deadline:
        time.sleep(0.05)
    out = subprocess.run(
        [os.environ["OCTOMESH_BIN"], "ask", "solo", "gate", "--mode", "agent",
         "--working-dir", str(wd)],
        capture_output=True,
    )
    (wd / "callback.err").write_bytes(out.stderr)
    (wd / "callback.tmp").write_bytes(out.stdout)
    (wd / "callback.tmp").rename(wd / "callback.json")
if prompt == "where":
    pathlib.Path("ran_here").write_text("1")
if prompt == "fail":
    print(json.dumps({"status": "EXEC_ERROR", "output": "", "error_message": "boom"}))
else:
    print(json.dumps({"status": "OK", "output": "done: " + prompt}))
"#;
/// Synthetic secret placed on a malformed config line; it must never be echoed.
const SENTINEL: &str = "SENTINEL_SYNTHETIC_7f3a";
const MCP_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Clone)]
struct Env {
    _root: std::rc::Rc<TempDir>,
    home: PathBuf,
    ws: PathBuf,
    /// `$XDG_CONFIG_HOME` for every command, selecting a config profile.
    xdg: Option<PathBuf>,
}

impl Env {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let home = base.join("home");
        let ws = base.join("ws");
        fs::create_dir_all(&home).unwrap();
        fs::create_dir_all(&ws).unwrap();
        write_config(&ws.join("octomesh.toml"), "solo");
        Self {
            _root: std::rc::Rc::new(root),
            home,
            ws,
            xdg: None,
        }
    }

    /// The same home and workspace with `$XDG_CONFIG_HOME` set to `xdg`.
    fn profile(&self, xdg: &Path) -> Self {
        Self {
            xdg: Some(xdg.to_owned()),
            ..self.clone()
        }
    }

    fn octo(&self, cwd: &Path) -> Command {
        let mut cmd = Command::new(OCTO);
        cmd.env_clear()
            .env("PATH", std::env::var_os("PATH").unwrap_or_default())
            .env("HOME", &self.home)
            .env("RUST_LOG", "warn")
            .current_dir(cwd);
        if let Some(xdg) = &self.xdg {
            cmd.env("XDG_CONFIG_HOME", xdg);
        }
        cmd
    }

    fn submit(&self, prompt: &str) -> String {
        self.submit_in(&self.ws, prompt, &[])
    }

    fn submit_in(&self, cwd: &Path, prompt: &str, extra: &[&str]) -> String {
        let out = self
            .octo(cwd)
            .args(extra)
            .args(["ask", "solo", prompt, "--mode", "agent", "--working-dir"])
            .arg(&self.ws)
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", stderr(&out));
        let status: Value = serde_json::from_slice(&out.stdout).unwrap();
        status["job_id"].as_str().unwrap().to_owned()
    }

    fn mcp(&self, envs: &[(&str, &str)]) -> Mcp {
        let mut cmd = self.octo(&self.ws);
        cmd.envs(envs.iter().copied());
        Mcp::spawn(cmd)
    }
}

fn write_config(path: &Path, peer: &str) {
    let toml = format!(
        "max_depth = 2\nadapter_runner = [\"python3\", \"-c\", '''{ADAPTER}''']\n\n\
         [roles]\nfast = [\"{peer}\"]\n\n[peers.{peer}]\nadapter = \"mock\"\ntimeout_secs = 30\n"
    );
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, toml).unwrap();
}

fn stdout(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
}

fn error_schema() -> Value {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/cli-error.v1.schema.json");
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

/// Check `value` against the flat `cli-error/1` schema: required keys, no
/// extra keys, the version constant, the code enum and string fields.
fn schema_violation(value: &Value) -> Option<String> {
    fn object_violation(value: &Value, schema: &Value) -> Option<String> {
        let Some(object) = value.as_object() else {
            return Some("not an object".into());
        };
        let properties = schema["properties"].as_object().unwrap();
        for key in schema["required"].as_array().unwrap() {
            if !object.contains_key(key.as_str().unwrap()) {
                return Some(format!("missing {key}"));
            }
        }
        if let Some(key) = object.keys().find(|k| !properties.contains_key(*k)) {
            return Some(format!("unexpected {key}"));
        }
        for (key, field) in object {
            let rule = &properties[key];
            if let Some(expected) = rule.get("const") {
                if field != expected {
                    return Some(format!("{key} is not {expected}"));
                }
            }
            if let Some(allowed) = rule["enum"].as_array() {
                if !allowed.contains(field) {
                    return Some(format!("{key} {field} is not in the enum"));
                }
            }
            if rule["type"] == "string" {
                let Some(text) = field.as_str() else {
                    return Some(format!("{key} is not a string"));
                };
                if text.chars().count() < rule["minLength"].as_u64().unwrap_or(0) as usize {
                    return Some(format!("{key} is too short"));
                }
            }
            if rule["type"] == "object" {
                if let Some(problem) = object_violation(field, rule) {
                    return Some(format!("{key}: {problem}"));
                }
            }
        }
        None
    }
    object_violation(value, &error_schema())
}

fn error_json(out: &Output, exit: i32, code: &str) -> Value {
    assert_eq!(out.status.code(), Some(exit), "stderr: {}", stderr(out));
    let value: Value = serde_json::from_slice(&out.stdout)
        .unwrap_or_else(|e| panic!("stdout is not JSON ({e}): {:?}", stdout(out)));
    assert_eq!(schema_violation(&value), None, "{value}");
    assert_eq!(
        error_schema()["$defs"]["exit_codes"]["const"][code],
        exit,
        "{code}"
    );
    assert!(stdout(out).ends_with("}\n") && stdout(out).lines().count() == 1);
    assert_eq!(value["error"]["code"], code, "{value}");
    assert!(value.get("job_id").is_none(), "{value}");
    // Scripts that grep for a "job_id" key must not find one on failure.
    assert!(!stdout(out).contains("\"job_id\""));
    assert!(!value["error"]["message"].as_str().unwrap().is_empty());
    assert!(!stderr(out).trim().is_empty());
    value
}

/// The `--db` value from an `unknown_job` hint.
fn hinted_db(message: &str) -> PathBuf {
    let (_, db) = message
        .rsplit_once("; pass --db ")
        .unwrap_or_else(|| panic!("no --db hint in {message}"));
    PathBuf::from(db)
}

/// A supervised `octo mcp-serve` child: every read has a deadline and the
/// child is killed on drop, so a stuck server cannot hang the test run.
struct Mcp {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: mpsc::Receiver<String>,
    next_id: u64,
}

impl Mcp {
    fn spawn(mut cmd: Command) -> Self {
        let mut child = cmd
            .arg("mcp-serve")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take();
        let reader = BufReader::new(child.stdout.take().unwrap());
        let (tx, lines) = mpsc::channel();
        std::thread::spawn(move || {
            for line in reader.lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            child,
            stdin,
            lines,
            next_id: 0,
        }
    }

    /// Call a tool and return `(is_error, text)`.
    fn call(&mut self, name: &str, arguments: Value) -> (bool, String) {
        self.next_id += 1;
        let frame = json!({
            "jsonrpc": "2.0", "id": self.next_id, "method": "tools/call",
            "params": {"name": name, "arguments": arguments}
        });
        writeln!(self.stdin.as_mut().unwrap(), "{frame}").unwrap();
        let line = self
            .lines
            .recv_timeout(MCP_DEADLINE)
            .unwrap_or_else(|e| panic!("no reply to {name} within {MCP_DEADLINE:?}: {e}"));
        let reply: Value = serde_json::from_str(&line).unwrap();
        assert_eq!(reply["id"], self.next_id, "{reply}");
        let result = &reply["result"];
        let text = result["content"][0]["text"].as_str().unwrap().to_owned();
        (result["isError"] == true, text)
    }

    fn shutdown(mut self) {
        drop(self.stdin.take());
        let deadline = Instant::now() + MCP_DEADLINE;
        while Instant::now() < deadline {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            std::thread::sleep(Duration::from_millis(20));
        }
        panic!("mcp-serve did not exit within {MCP_DEADLINE:?} after stdin closed");
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

#[test]
fn cli_error_golden_vectors_match_the_schema() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../schemas/examples/cli-error/v1");
    for (dir, valid) in [("valid", true), ("invalid", false)] {
        let mut count = 0;
        for entry in fs::read_dir(root.join(dir)).unwrap() {
            let path = entry.unwrap().path();
            let value: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
            assert_eq!(
                schema_violation(&value).is_none(),
                valid,
                "{}",
                path.display()
            );
            count += 1;
        }
        assert!(count > 0, "no {dir} vectors");
    }
}

#[test]
fn job_status_empty_id_is_machine_readable_error() {
    let env = Env::new();
    let out = env
        .octo(&env.ws)
        .args(["job", "status", ""])
        .output()
        .unwrap();
    error_json(&out, 3, "invalid_job_id");
}

#[test]
fn job_status_unknown_id_hint_leads_to_the_real_job() {
    let env = Env::new();
    let missing = uuid::Uuid::new_v4().to_string();
    let out = env
        .octo(&env.ws)
        .args(["job", "status", &missing])
        .output()
        .unwrap();
    let value = error_json(&out, 3, "unknown_job");
    assert!(value["error"]["db"].as_str().unwrap().ends_with("state.db"));
    assert!(!value["error"]["message"]
        .as_str()
        .unwrap()
        .contains("pass --db"));

    // A real job in the workspace store, looked up with --db pointing elsewhere.
    let id = env.submit("hello");
    let other = env.home.join("other/state.db");
    let sub = env.ws.join("nested");
    fs::create_dir_all(&sub).unwrap();
    let out = env
        .octo(&sub)
        .args(["job", "status", &id, "--db"])
        .arg(&other)
        .output()
        .unwrap();
    let value = error_json(&out, 3, "unknown_job");
    let db = hinted_db(value["error"]["message"].as_str().unwrap());
    assert_eq!(db, env.ws.join(".octomesh/state.db"));

    let out = env
        .octo(&sub)
        .args(["job", "status", &id, "--db"])
        .arg(&db)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["job_id"], id.as_str());
}

#[test]
fn job_in_legacy_cwd_store_is_found_through_the_hint() {
    let env = Env::new();
    let sub = env.ws.join("nested");
    fs::create_dir_all(&sub).unwrap();
    // `--config` without `--db` stores jobs under ./.octomesh, as every
    // subdirectory invocation did before ancestor discovery.
    let config = env.ws.join("octomesh.toml");
    let id = env.submit_in(&sub, "gate", &["--config", config.to_str().unwrap()]);
    let legacy = sub.join(".octomesh/state.db");
    assert!(sub.join(".octomesh/state.db.jobs").join(&id).is_dir());

    // An implicit lookup keeps using the populated former store, so the hint
    // is for callers that chose the workspace store explicitly.
    let out = env
        .octo(&sub)
        .args(["job", "status", &id])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let ws_db = env.ws.join(".octomesh/state.db");
    let out = env
        .octo(&sub)
        .args(["--db", ws_db.to_str().unwrap(), "job", "status", &id])
        .output()
        .unwrap();
    let value = error_json(&out, 3, "unknown_job");
    assert_eq!(
        value["error"]["db"],
        env.ws.join(".octomesh/state.db").to_str().unwrap()
    );
    assert_eq!(
        hinted_db(value["error"]["message"].as_str().unwrap()),
        legacy
    );

    // Following the hint keeps polling the live job to completion.
    fs::write(env.ws.join("gate.release"), "").unwrap();
    let out = env
        .octo(&sub)
        .args(["job", "wait", &id, "--timeout", "60", "--interval", "50"])
        .arg("--db")
        .arg(&legacy)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["state"], "succeeded");
}

#[test]
fn ask_agent_validation_failure_prints_json_error() {
    let env = Env::new();
    let out = env
        .octo(&env.ws)
        .args(["ask", "solo", "task", "--mode", "agent", "--working-dir"])
        .arg(env.ws.join("does-not-exist"))
        .output()
        .unwrap();
    let value = error_json(&out, 2, "invalid_request");
    assert!(value["error"]["config"]
        .as_str()
        .unwrap()
        .ends_with("octomesh.toml"));
}

#[test]
fn readonly_with_explicit_agent_mode_is_rejected() {
    let env = Env::new();
    let out = env
        .octo(&env.ws)
        .args(["ask", "solo", "task", "--readonly", "--mode", "agent"])
        .args(["--working-dir"])
        .arg(&env.ws)
        .output()
        .unwrap();
    error_json(&out, 2, "invalid_request");
    assert!(!stdout(&out).contains("resolved_peer"));

    // An inherited readonly session keeps the quick path with a warning.
    let out = env
        .octo(&env.ws)
        .env("OCTOMESH_READONLY", "1")
        .args(["ask", "solo", "task", "--mode", "agent", "--working-dir"])
        .arg(&env.ws)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).starts_with("[octo] resolved_peer=solo"));
    assert!(stderr(&out).contains("readonly forces quick mode"));
}

#[test]
fn usage_errors_use_the_json_contract_and_help_is_unchanged() {
    let env = Env::new();
    let id = uuid::Uuid::new_v4().to_string();
    let cases: [&[&str]; 7] = [
        &["ask", "solo", "task", "--mode", "bogus"],
        &["ask", "solo"],
        &["job", "wait", &id, "--interval", "soon"],
        &["--db", "custom.db", "job", "status"],
        // A missing subcommand is a usage failure, not help.
        &["job"],
        &["--db", "custom.db", "job"],
        // A missing option value must not swallow the next option.
        &["ask", "solo", "x", "--config", "--mode", "bad"],
    ];
    let ws_config = env.ws.join("octomesh.toml");
    for args in cases {
        let out = env.octo(&env.ws).args(args).output().unwrap();
        let value = error_json(&out, 2, "invalid_request");
        let message = value["error"]["message"].as_str().unwrap();
        assert!(!message.contains('\n'), "{message}");
        assert!(!message.starts_with("error:"), "{message}");
        if !args.contains(&"--db") {
            assert_eq!(
                value["error"]["config"],
                ws_config.to_str().unwrap(),
                "{args:?}"
            );
        }
    }
    let out = env.octo(&env.ws).arg("job").output().unwrap();
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(value["error"]["message"]
        .as_str()
        .unwrap()
        .contains("'octo job' requires a subcommand"));
    let out = env
        .octo(&env.ws)
        .args(["--db", "custom.db", "job", "status"])
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(
        value["error"]["db"],
        env.ws.join("custom.db").to_str().unwrap()
    );

    // Inline values that begin with a hyphen are paths, as clap reads them.
    fs::copy(&ws_config, env.ws.join("-config.toml")).unwrap();
    for (flag, key, name) in [
        ("--db=-state.db", "db", "-state.db"),
        ("--config=-config.toml", "config", "-config.toml"),
    ] {
        let out = env
            .octo(&env.ws)
            .args([flag, "ask", "solo", "x", "--mode", "bad"])
            .output()
            .unwrap();
        let value = error_json(&out, 2, "invalid_request");
        assert_eq!(
            value["error"][key],
            env.ws.join(name).to_str().unwrap(),
            "{flag}: {value}"
        );
    }

    // The largest accepted timeout must not overflow the deadline.
    let out = env
        .octo(&env.ws)
        .args(["job", "wait", &id, "--timeout", &u64::MAX.to_string()])
        .output()
        .unwrap();
    error_json(&out, 2, "invalid_request");

    for args in [
        &["ask", "--help"][..],
        &["job", "wait", "--help"],
        &["--version"],
    ] {
        let out = env.octo(&env.ws).args(args).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "{args:?}: {}", stderr(&out));
        assert!(serde_json::from_slice::<Value>(&out.stdout).is_err());
    }
    // Commands without the JSON contract keep clap's plain usage error.
    let out = env
        .octo(&env.ws)
        .args(["status", "--bogus"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    assert!(out.stdout.is_empty());
}

#[test]
fn non_utf8_path_arguments_never_crash_json_output() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let env = Env::new();
    let bad_db = env.ws.join(OsString::from_vec(b"st\xffate.db".to_vec()));
    let lossy = bad_db.to_string_lossy().into_owned();

    for args in [
        &["job", "status", "bad"][..],
        &["ask", "solo", "x", "--mode", "bogus"],
    ] {
        let out = env
            .octo(&env.ws)
            .arg("--db")
            .arg(&bad_db)
            .args(args)
            .output()
            .unwrap();
        let exit = if args[0] == "job" { 3 } else { 2 };
        let code = if args[0] == "job" {
            "invalid_job_id"
        } else {
            "invalid_request"
        };
        let value = error_json(&out, exit, code);
        assert_eq!(value["error"]["db"], lossy.as_str(), "{args:?}");
    }

    // The same bytes inline (`--db=...`) on the usage-error path.
    let mut inline = b"--db=".to_vec();
    inline.extend_from_slice(bad_db.as_os_str().as_encoded_bytes());
    let out = env
        .octo(&env.ws)
        .arg(OsString::from_vec(inline))
        .args(["ask", "solo", "x", "--mode", "bogus"])
        .output()
        .unwrap();
    let value = error_json(&out, 2, "invalid_request");
    assert_eq!(value["error"]["db"], lossy.as_str());

    // A readable config whose path holds a non-UTF-8 byte.
    let bad_config = env.ws.join(OsString::from_vec(b"mesh\xff.toml".to_vec()));
    fs::copy(env.ws.join("octomesh.toml"), &bad_config).unwrap();
    let out = env
        .octo(&env.ws)
        .arg("--config")
        .arg(&bad_config)
        .args(["status", "--json"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config"], bad_config.to_string_lossy().as_ref());
    assert_eq!(status["config_source"], "flag");
}

#[test]
fn config_parse_errors_never_echo_config_source() {
    let env = Env::new();
    let config = env.ws.join("octomesh.toml");
    let valid = fs::read_to_string(&config).unwrap();
    let broken = [
        format!("{valid}\n[peers.solo.env]\nTOKEN = {SENTINEL}\n"),
        format!("{valid}\n[peers.solo.env]\nTOKEN = 42\nOTHER = \"{SENTINEL}\"\n"),
        valid.replace("max_depth = 2", &format!("max_depth = \"{SENTINEL}\"")),
    ];
    for text in broken {
        fs::write(&config, &text).unwrap();
        let out = env
            .octo(&env.ws)
            .args(["ask", "solo", "task"])
            .output()
            .unwrap();
        let value = error_json(&out, 1, "invalid_config");
        let message = value["error"]["message"].as_str().unwrap();
        assert!(message.contains("line "), "{message}");
        assert!(message.contains("octomesh.toml"), "{message}");
        for args in [&["ask", "solo", "task"][..], &["status"], &["mcp-serve"]] {
            let out = env
                .octo(&env.ws)
                .args(args)
                .stdin(Stdio::null())
                .output()
                .unwrap();
            assert!(!out.status.success(), "{args:?}");
            for stream in [stdout(&out), stderr(&out)] {
                assert!(!stream.contains(SENTINEL), "{args:?} leaked: {stream}");
                assert!(!stream.contains("TOKEN"), "{args:?} leaked: {stream}");
            }
        }
    }
}

#[test]
fn job_wait_returns_terminal_state_and_exit_codes() {
    let env = Env::new();
    let wait = |id: &str, extra: &[&str]| {
        env.octo(&env.ws)
            .args(["job", "wait", id, "--interval", "50"])
            .args(extra)
            .output()
            .unwrap()
    };

    let ok = env.submit("hello");
    let out = wait(&ok, &["--timeout", "60"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["state"], "succeeded");
    assert_eq!(status["job_id"], ok.as_str());

    let failed = env.submit("fail");
    let out = wait(&failed, &["--timeout", "60"]);
    assert_eq!(out.status.code(), Some(5), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["state"], "failed");

    let gated = env.submit("gate");
    let out = wait(&gated, &["--timeout", "1"]);
    assert_eq!(out.status.code(), Some(124), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["wait_timed_out"], true);
    assert_eq!(status["job_id"], gated.as_str());

    // A poll interval longer than the timeout must not oversleep the deadline.
    let started = Instant::now();
    let out = env
        .octo(&env.ws)
        .args([
            "job",
            "wait",
            &gated,
            "--timeout",
            "1",
            "--interval",
            "60000",
        ])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(124), "{}", stderr(&out));
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "{:?}",
        started.elapsed()
    );

    fs::write(env.ws.join("gate.release"), "").unwrap();
    let out = wait(&gated, &["--timeout", "60"]);
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));

    let out = wait("", &[]);
    error_json(&out, 3, "invalid_job_id");
    let out = wait(&uuid::Uuid::new_v4().to_string(), &[]);
    error_json(&out, 3, "unknown_job");
}

#[test]
fn workspace_subdirectory_uses_ancestor_config_and_store() {
    let env = Env::new();
    write_config(&env.home.join(".config/octomesh/octomesh.toml"), "global");
    let sub = env.ws.join("a/b");
    fs::create_dir_all(sub.join(".git")).unwrap();
    let ws_db = env.ws.join(".octomesh/state.db");

    // Plain-text status first, so the store check does not depend on --json.
    let out = env.octo(&sub).arg("status").output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let text = stdout(&out);
    assert!(
        text.contains(&format!("State DB: {}", ws_db.display())),
        "{text}"
    );
    assert!(text.contains("(source: ancestor)"), "{text}");
    assert!(text.contains("Jobs: "), "{text}");

    // A job submitted from the subdirectory lands in the workspace store.
    let id = env.submit_in(&sub, "hello", &[]);
    assert!(env.ws.join(".octomesh/state.db.jobs").join(&id).is_dir());
    assert!(!sub.join(".octomesh").exists());

    let out = env.octo(&sub).args(["status", "--json"]).output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "ancestor", "{status}");
    assert_eq!(
        status["config"],
        env.ws.join("octomesh.toml").to_str().unwrap()
    );
    assert_eq!(status["db"], ws_db.to_str().unwrap());
    assert!(status["peers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|peer| peer["peer_name"] == "solo"));
}

/// A workspace config whose adapter runner lives in the workspace and is
/// named relative to it, as `octo init` sets it up (`--project adapters`).
fn write_workspace_relative_runner(ws: &Path) {
    let adapters = ws.join("adapters");
    fs::create_dir_all(&adapters).unwrap();
    fs::write(
        adapters.join("runner.py"),
        "import json, os, sys\nreq = json.load(sys.stdin)\n\
         print(json.dumps({\"status\": \"OK\", \"output\": \"done: \" + req[\"prompt\"] \
         + \" in \" + req[\"working_dir\"] + \" from \" + os.getcwd()}))\n",
    )
    .unwrap();
    fs::write(
        ws.join("octomesh.toml"),
        "max_depth = 2\nadapter_runner = [\"python3\", \"runner.py\"]\n\
         adapter_runner_dir = \"adapters\"\n\n[roles]\nfast = [\"solo\"]\n\n\
         [peers.solo]\nadapter = \"mock\"\ntimeout_secs = 30\n",
    )
    .unwrap();
}

#[test]
fn workspace_relative_runner_works_from_a_subdirectory() {
    let env = Env::new();
    write_workspace_relative_runner(&env.ws);
    let adapters = env.ws.join("adapters");
    let sub = env.ws.join("a/b");
    fs::create_dir_all(&sub).unwrap();
    let expected = |prompt: &str, dir: &Path| {
        format!(
            "done: {prompt} in {} from {}",
            dir.display(),
            adapters.display()
        )
    };

    // Detached job from the subdirectory, with the caller's `--working-dir .`
    // still resolved against the invocation directory.
    let out = env
        .octo(&sub)
        .args([
            "ask",
            "solo",
            "hello",
            "--mode",
            "agent",
            "--working-dir",
            ".",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let submitted: Value = serde_json::from_slice(&out.stdout).unwrap();
    let id = submitted["job_id"].as_str().unwrap().to_owned();
    let out = env
        .octo(&sub)
        .args(["job", "wait", &id, "--timeout", "60"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stdout(&out));
    let out = env
        .octo(&sub)
        .args(["job", "result", &id])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["status"]["state"], "succeeded", "{result}");
    assert_eq!(
        result["outcome"]["result"]["output"],
        expected("hello", &sub),
        "{result}"
    );

    // Quick requests use the same runner directory.
    let out = env
        .octo(&sub)
        .args(["ask", "solo", "quick", "--working-dir", "."])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let quick = stdout(&out);
    assert!(quick.contains(&expected("quick", &sub)), "{quick}");

    // The MCP server started in the subdirectory resolves it the same way.
    let mut mcp = Mcp::spawn(env.octo(&sub));
    let agent = json!({"target": "solo", "prompt": "mcp", "mode": "agent", "working_dir": sub});
    let (is_error, text) = mcp.call("mesh_ask", agent);
    assert!(!is_error, "{text}");
    let submitted: Value = serde_json::from_str(&text).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();
    let finished = mcp_job_outcome(&mut mcp, &job_id);
    assert_eq!(finished["status"]["state"], "succeeded", "{finished}");
    assert_eq!(
        finished["outcome"]["result"]["output"],
        expected("mcp", &sub),
        "{finished}"
    );
    mcp.shutdown();
}

/// Seed one unread message for `solo` and one succeeded job into `db`, the
/// store a pre-ancestor-discovery binary used by default. Returns the job id.
fn seed_legacy_store(env: &Env, cwd: &Path, db: &Path) -> String {
    let db_arg = ["--db", db.to_str().unwrap()];
    let out = env
        .octo(cwd)
        .args(db_arg)
        .args(["send", "solo", "before the upgrade"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let id = env.submit_in(cwd, "hello", &db_arg);
    let out = env
        .octo(cwd)
        .args(db_arg)
        .args(["job", "wait", &id, "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    id
}

/// After an upgrade, unchanged commands from the same directory still read
/// the populated store, and the workspace store is neither used nor created.
fn assert_unchanged_commands_read(env: &Env, cwd: &Path, legacy: &Path, job_id: &str) {
    let ws_db = env.ws.join(".octomesh/state.db");
    let out = env
        .octo(cwd)
        .args(["inbox", "--peer", "solo"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("(unread: 1)"), "{}", stdout(&out));
    assert!(
        stdout(&out).contains("before the upgrade"),
        "{}",
        stdout(&out)
    );
    assert!(
        stderr(&out).contains("using the existing state DB"),
        "{}",
        stderr(&out)
    );

    let out = env
        .octo(cwd)
        .args(["job", "result", job_id])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["status"]["state"], "succeeded", "{result}");
    assert_eq!(result["outcome"]["result"]["output"], "done: hello");

    let out = env.octo(cwd).args(["status", "--json"]).output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["db"], legacy.to_str().unwrap(), "{status}");
    assert_eq!(status["db_source"], "legacy", "{status}");
    assert!(!ws_db.exists(), "the workspace store was created");

    // Choosing the workspace store explicitly still works.
    let out = env
        .octo(cwd)
        .args(["--db", ws_db.to_str().unwrap(), "inbox", "--peer", "solo"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("(unread: 0)"), "{}", stdout(&out));
    assert!(
        !stderr(&out).contains("existing state DB"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn upgrade_keeps_a_populated_global_store_for_a_workspace_subdirectory() {
    let env = Env::new();
    // The global config is a link to the workspace config: both config paths
    // name the same file, but the stores differ.
    let global_dir = env.home.join(".octomesh");
    fs::create_dir_all(&global_dir).unwrap();
    std::os::unix::fs::symlink(
        env.ws.join("octomesh.toml"),
        global_dir.join("octomesh.toml"),
    )
    .unwrap();
    let sub = env.ws.join("nested/dir");
    fs::create_dir_all(&sub).unwrap();
    let legacy = global_dir.join("state.db");
    let job_id = seed_legacy_store(&env, &sub, &legacy);

    assert_unchanged_commands_read(&env, &sub, &legacy, &job_id);
    let out = env.octo(&sub).args(["status", "--json"]).output().unwrap();
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "global", "{status}");
    assert_eq!(
        status["config"],
        global_dir.join("octomesh.toml").to_str().unwrap()
    );
}

#[test]
fn upgrade_keeps_a_populated_cwd_store_for_a_workspace_subdirectory() {
    let env = Env::new();
    let sub = env.ws.join("nested");
    fs::create_dir_all(&sub).unwrap();
    let legacy = sub.join(".octomesh/state.db");
    let job_id = seed_legacy_store(&env, &sub, &legacy);
    assert_unchanged_commands_read(&env, &sub, &legacy, &job_id);
}

/// Two config profiles (`$XDG_CONFIG_HOME`) share one home and workspace
/// directory but have their own global config and DB. Profile A's workspace
/// choice must not hide profile B's populated former store.
#[test]
fn one_profiles_workspace_choice_keeps_another_profiles_store() {
    let env = Env::new();
    let xdg_a = env.home.join("profile-a");
    let xdg_b = env.home.join("profile-b");
    write_config(&xdg_a.join("octomesh/octomesh.toml"), "solo");
    write_config(&xdg_b.join("octomesh/octomesh.toml"), "solo");
    let (a, b) = (env.profile(&xdg_a), env.profile(&xdg_b));
    let sub = env.ws.join("nested");
    fs::create_dir_all(&sub).unwrap();
    let b_db = xdg_b.join("octomesh/state.db");
    let job_id = seed_legacy_store(&b, &sub, &b_db);

    // Profile A's global store is unused, so A chooses the workspace store.
    let out = a.octo(&sub).args(["status", "--json"]).output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["db_source"], "workspace", "{status}");

    // Profile B's unchanged commands still read its populated store.
    let out = b
        .octo(&sub)
        .args(["inbox", "--peer", "solo"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("(unread: 1)"), "{}", stdout(&out));
    assert!(
        stdout(&out).contains("before the upgrade"),
        "{}",
        stdout(&out)
    );
    let out = b
        .octo(&sub)
        .args(["job", "result", &job_id])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stdout(&out));
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(result["status"]["state"], "succeeded", "{result}");
    assert_eq!(result["outcome"]["result"]["output"], "done: hello");
    let out = b.octo(&sub).args(["status", "--json"]).output().unwrap();
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["db"], b_db.to_str().unwrap(), "{status}");
    assert_eq!(status["db_source"], "legacy", "{status}");

    // Profile A keeps the workspace store after B's lookups.
    let out = a.octo(&sub).args(["status", "--json"]).output().unwrap();
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["db_source"], "workspace", "{status}");
}

#[test]
fn an_empty_legacy_store_does_not_block_ancestor_discovery() {
    let env = Env::new();
    let global_dir = env.home.join(".octomesh");
    write_config(&global_dir.join("octomesh.toml"), "solo");
    let sub = env.ws.join("nested");
    fs::create_dir_all(&sub).unwrap();
    // A pre-upgrade `status` created the global store but left it empty.
    let out = env
        .octo(&sub)
        .args([
            "--db",
            global_dir.join("state.db").to_str().unwrap(),
            "status",
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(global_dir.join("state.db").is_file());

    let out = env.octo(&sub).args(["status", "--json"]).output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "ancestor", "{status}");
    assert_eq!(status["db_source"], "workspace", "{status}");
    assert!(
        !stderr(&out).contains("existing state DB"),
        "{}",
        stderr(&out)
    );
}

/// `job status`, `job result` and `job cancel` for a running job from `cwd`
/// with implicit paths: none of them may report the job as unknown.
fn assert_running_job_reachable(env: &Env, cwd: &Path, id: &str) {
    for cmd in ["status", "result"] {
        let out = env.octo(cwd).args(["job", cmd, id]).output().unwrap();
        assert_eq!(out.status.code(), Some(0), "job {cmd}: {}", stdout(&out));
    }
    let out = env.octo(cwd).args(["status", "--json"]).output().unwrap();
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["db_source"], "workspace", "{status}");
}

fn cancel_and_release(env: &Env, cwd: &Path, id: &str) {
    let out = env.octo(cwd).args(["job", "cancel", id]).output().unwrap();
    fs::write(env.ws.join("gate.release"), "1").unwrap();
    assert_eq!(out.status.code(), Some(0), "job cancel: {}", stdout(&out));
}

#[test]
fn an_unrelated_write_to_the_global_store_keeps_a_workspace_caller() {
    let env = Env::new();
    let global_dir = env.home.join(".octomesh");
    write_config(&global_dir.join("octomesh.toml"), "prior");
    let global_db = global_dir.join("state.db");
    let sub = env.ws.join("nested/dir");
    let other_sub = env.ws.join("other");
    let outside = env.home.join("elsewhere");
    for dir in [&sub, &other_sub, &outside] {
        fs::create_dir_all(dir).unwrap();
    }

    // The global store is unused, so the workspace store is chosen.
    let id = env.submit_in(&sub, "gate", &[]);
    let out = env
        .octo(&sub)
        .args(["job", "wait", &id, "--timeout", "1"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(124), "{}", stderr(&out));

    // One ordinary message from outside the workspace populates the global store.
    let out = env
        .octo(&outside)
        .args(["send", "prior", "unrelated"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let out = env
        .octo(&outside)
        .args(["status", "--json"])
        .output()
        .unwrap();
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["db"], global_db.to_str().unwrap(), "{status}");

    assert_running_job_reachable(&env, &sub, &id);
    // Another directory of the same workspace shares the choice.
    assert_running_job_reachable(&env, &other_sub, &id);
    let out = env.octo(&sub).args(["status", "--json"]).output().unwrap();
    assert!(
        !stderr(&out).contains("existing state DB"),
        "{}",
        stderr(&out)
    );
    cancel_and_release(&env, &sub, &id);
}

#[test]
fn an_unrelated_write_to_the_cwd_store_keeps_a_workspace_caller() {
    // No global config: the former default store is `./.octomesh/state.db`.
    let env = Env::new();
    let sub = env.ws.join("nested");
    fs::create_dir_all(&sub).unwrap();
    let id = env.submit_in(&sub, "gate", &[]);

    // An explicit config without an explicit DB writes to the cwd store.
    let other_cfg = env.home.join("other/octomesh.toml");
    write_config(&other_cfg, "remote");
    let out = env
        .octo(&sub)
        .args(["--config", other_cfg.to_str().unwrap()])
        .args(["send", "remote", "unrelated"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(sub.join(".octomesh/state.db").is_file());

    assert_running_job_reachable(&env, &sub, &id);
    cancel_and_release(&env, &sub, &id);
}

/// Submit `<target> hello` as an agent job from `cwd` and return the peer that ran
/// it, or the error JSON of a failed submission.
fn routed_peer(
    env: &Env,
    cwd: &Path,
    target: &str,
    args: &[&str],
    envs: &[(&str, &Path)],
) -> Value {
    let out = env
        .octo(cwd)
        .envs(envs.iter().copied())
        .args(args)
        .args(["ask", target, "hello", "--mode", "agent", "--working-dir"])
        .arg(&env.ws)
        .output()
        .unwrap();
    if !out.status.success() {
        return serde_json::from_slice(&out.stdout).unwrap_or(Value::Null);
    }
    let id = serde_json::from_slice::<Value>(&out.stdout).unwrap()["job_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let out = env
        .octo(cwd)
        .envs(envs.iter().copied())
        .args(args)
        .args(["job", "wait", &id, "--timeout", "30", "--interval", "50"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let out = env
        .octo(cwd)
        .envs(envs.iter().copied())
        .args(args)
        .args(["job", "result", &id])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let result: Value = serde_json::from_slice(&out.stdout).unwrap();
    result["outcome"]["result"]["resolved_peer"].clone()
}

#[test]
fn an_explicit_db_keeps_the_routing_of_the_global_config() {
    let env = Env::new();
    // Distinct configs: the global one routes `fast` to `prior`, the
    // workspace one routes `fast` to `solo`.
    let global_dir = env.home.join(".octomesh");
    write_config(&global_dir.join("octomesh.toml"), "prior");
    let sub = env.ws.join("nested/dir");
    fs::create_dir_all(&sub).unwrap();
    let global_db = global_dir.join("state.db");
    let ws_db = env.ws.join(".octomesh/state.db");
    let other_db = env.home.join("pinned/state.db");
    let global_db_s = global_db.to_str().unwrap();

    // The pinned global store, empty first and populated afterwards, through
    // the flag and the environment: the routing must never change.
    for _ in 0..2 {
        assert_eq!(
            routed_peer(&env, &sub, "fast", &["--db", global_db_s], &[]),
            "prior"
        );
        assert_eq!(
            routed_peer(&env, &sub, "prior", &["--db", global_db_s], &[]),
            "prior"
        );
        assert_eq!(
            routed_peer(&env, &sub, "fast", &[], &[("OCTOMESH_DB", &global_db)]),
            "prior"
        );
        assert_eq!(
            routed_peer(&env, &sub, "prior", &[], &[("OCTOMESH_DB", &global_db)]),
            "prior"
        );
    }
    // Any other pinned store was routed by the global config before, too.
    assert_eq!(
        routed_peer(
            &env,
            &sub,
            "fast",
            &["--db", other_db.to_str().unwrap()],
            &[]
        ),
        "prior"
    );
    assert_eq!(
        routed_peer(&env, &sub, "fast", &[], &[("OCTOMESH_DB", &other_db)]),
        "prior"
    );

    let out = env
        .octo(&sub)
        .args(["--db", global_db_s, "status", "--json"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "global", "{status}");
    assert_eq!(status["db_source"], "flag", "{status}");
    assert!(
        stderr(&out).contains("using the global config"),
        "{}",
        stderr(&out)
    );

    // Pinning the workspace store does not select the workspace config either:
    // the DB path alone never changes routing, for direct targets and roles.
    let ws_db_s = ws_db.to_str().unwrap();
    for _ in 0..2 {
        for target in ["fast", "prior"] {
            assert_eq!(
                routed_peer(&env, &sub, target, &["--db", ws_db_s], &[]),
                "prior"
            );
            assert_eq!(
                routed_peer(&env, &sub, target, &[], &[("OCTOMESH_DB", &ws_db)]),
                "prior"
            );
        }
    }
    let out = env
        .octo(&sub)
        .args(["--db", ws_db_s, "status", "--json"])
        .output()
        .unwrap();
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "global", "{status}");
    assert!(
        stderr(&out).contains("using the global config"),
        "{}",
        stderr(&out)
    );
    // The workspace config is an explicit opt-in.
    let ws_cfg_s = env.ws.join("octomesh.toml");
    let args = ["--config", ws_cfg_s.to_str().unwrap(), "--db", ws_db_s];
    assert_eq!(routed_peer(&env, &sub, "fast", &args, &[]), "solo");

    // An explicit config wins over the pinned store's former config.
    let ws_cfg = env.ws.join("octomesh.toml");
    let args = ["--config", ws_cfg.to_str().unwrap(), "--db", global_db_s];
    assert_eq!(routed_peer(&env, &sub, "fast", &args, &[]), "solo");
    let err = routed_peer(&env, &sub, "prior", &args, &[]);
    assert_eq!(err["error"]["code"], "unknown_target", "{err}");

    // The implicit form still keeps the populated global store with its config.
    assert_eq!(routed_peer(&env, &sub, "fast", &[], &[]), "prior");
}

#[test]
fn inaccessible_job_directory_is_not_an_unknown_job() {
    use std::os::unix::fs::PermissionsExt;
    // Root ignores directory permissions, so the failure cannot be provoked.
    if unsafe { libc::geteuid() } == 0 {
        return;
    }
    let env = Env::new();
    let id = env.submit("hello");
    let out = env
        .octo(&env.ws)
        .args(["job", "wait", &id, "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    let root = env.ws.join(".octomesh/state.db.jobs");
    fs::set_permissions(&root, fs::Permissions::from_mode(0o000)).unwrap();
    let out = env
        .octo(&env.ws)
        .args(["job", "status", &id])
        .output()
        .unwrap();
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700)).unwrap();
    let error = error_json(&out, 1, "internal");
    assert!(
        error["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Could not access job directory"),
        "{error}"
    );
}

#[test]
fn status_warns_when_cwd_file_overrides_env_config() {
    let env = Env::new();
    let other = env.home.join("elsewhere/octomesh.toml");
    write_config(&other, "remote");
    let out = env
        .octo(&env.ws)
        .env("OCTOMESH_CONFIG", &other)
        .args(["status", "--json"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "cwd");
    assert!(
        stderr(&out).contains("overrides $OCTOMESH_CONFIG"),
        "{}",
        stderr(&out)
    );
}

#[test]
fn mcp_job_errors_carry_codes() {
    let env = Env::new();
    let mut mcp = env.mcp(&[]);

    let (is_error, text) = mcp.call("mesh_job_status", json!({"job_id": ""}));
    assert!(is_error);
    assert!(text.contains("[invalid_job_id]"), "{text}");

    let unknown = uuid::Uuid::new_v4().to_string();
    let (is_error, text) = mcp.call("mesh_job_result", json!({"job_id": unknown}));
    assert!(is_error);
    assert!(text.contains("[unknown_job]"), "{text}");

    mcp.shutdown();
}

#[test]
fn mcp_ask_rejects_readonly_agent_and_classifies_argument_errors() {
    let env = Env::new();
    let jobs = env.ws.join(".octomesh/state.db.jobs");
    let mut mcp = env.mcp(&[]);
    let ask = |extra: Value| {
        let mut args = json!({"target": "solo", "prompt": "task", "working_dir": env.ws});
        args.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        args
    };

    let (is_error, text) = mcp.call("mesh_ask", ask(json!({"readonly": true, "mode": "agent"})));
    assert!(is_error, "{text}");
    assert!(text.contains("[invalid_request]"), "{text}");
    assert!(!text.contains("resolved_peer"), "{text}");
    let job_count = fs::read_dir(&jobs).map(|d| d.count()).unwrap_or(0);
    assert_eq!(job_count, 0);

    for bad in [
        json!({"mode": "bogus"}),
        json!({"depth": "deep"}),
        json!({"readonly": "yes"}),
        json!({"working_dir": 7}),
    ] {
        let (is_error, text) = mcp.call("mesh_ask", ask(bad.clone()));
        assert!(is_error, "{bad}: {text}");
        assert!(
            text.starts_with("mesh_ask failed: [invalid_request] "),
            "{bad}: {text}"
        );
    }

    // readonly alone still runs quick.
    let (is_error, text) = mcp.call("mesh_ask", ask(json!({"readonly": true})));
    assert!(!is_error, "{text}");
    assert!(text.contains("resolved_peer"), "{text}");
    mcp.shutdown();

    // An inherited readonly session keeps quick mode but says so.
    let mut mcp = env.mcp(&[("OCTOMESH_READONLY", "1")]);
    let (is_error, text) = mcp.call("mesh_ask", ask(json!({"mode": "agent"})));
    assert!(!is_error, "{text}");
    let body: Value = serde_json::from_str(&text).unwrap();
    assert!(body.get("job_id").is_none(), "{body}");
    assert_eq!(body["resolved_peer"], "solo");
    assert!(body["warning"]
        .as_str()
        .unwrap()
        .contains("readonly forces quick mode"));
    mcp.shutdown();
}

#[test]
fn mcp_status_reports_the_serving_config_and_pending_edits() {
    let env = Env::new();
    let config = env.ws.join("octomesh.toml");
    let mut mcp = env.mcp(&[]);
    let status = |mcp: &mut Mcp| -> Value {
        let (is_error, text) = mcp.call("mesh_status", json!({}));
        assert!(!is_error, "{text}");
        serde_json::from_str(&text).unwrap()
    };

    let before = status(&mut mcp);
    assert_eq!(before["config_reload_pending"], false, "{before}");
    let capacity = before["peers"][0]["max_concurrent"].clone();
    assert_ne!(capacity, 7);

    // Edit capacity, add a role and a peer, and repoint an existing role at
    // the new peer while the server runs.
    let edited = fs::read_to_string(&config).unwrap().replace(
        "timeout_secs = 30\n",
        "timeout_secs = 30\nmax_concurrent = 7\n",
    ) + "\n[peers.extra]\nadapter = \"mock\"\n";
    let edited = edited
        .replace("[roles]\n", "[roles]\nwide = [\"extra\"]\n")
        .replace("fast = [\"solo\"]", "fast = [\"extra\"]");
    assert!(edited.contains("fast = [\"extra\"]"));
    fs::write(&config, edited).unwrap();

    let after = status(&mut mcp);
    assert_eq!(after["config_reload_pending"], true, "{after}");
    assert_eq!(after["config_reload_error"], Value::Null, "{after}");
    assert_eq!(after["roles"], before["roles"], "{after}");
    // `max_concurrent` is the one live setting: status reports the limit
    // admission enforces now, not the one loaded at start.
    assert_ne!(after["peers"][0]["max_concurrent"], capacity, "{after}");
    assert_eq!(after["peers"][0]["max_concurrent"], 7, "{after}");
    assert!(!after["peers"]
        .as_array()
        .unwrap()
        .iter()
        .any(|p| p["peer_name"] == "extra"));

    // What status advertises is what mesh_ask serves.
    for target in ["extra", "wide"] {
        let (is_error, text) = mcp.call("mesh_ask", json!({"target": target, "prompt": "x"}));
        assert!(is_error, "{text}");
        assert!(text.contains("[unknown_target]"), "{text}");
    }
    let (is_error, text) = mcp.call("mesh_ask", json!({"target": "fast", "prompt": "x"}));
    assert!(!is_error, "{text}");
    assert!(text.contains("\"resolved_peer\": \"solo\""), "{text}");

    // Detached jobs run under the same served configuration: admission and
    // the worker both resolve the role to the original peer.
    let agent = |target: &str| json!({"target": target, "prompt": "x", "mode": "agent", "working_dir": env.ws});
    for target in ["extra", "wide"] {
        let (is_error, text) = mcp.call("mesh_ask", agent(target));
        assert!(is_error, "{text}");
        assert!(text.contains("[unknown_target]"), "{text}");
    }
    let (is_error, text) = mcp.call("mesh_ask", agent("fast"));
    assert!(!is_error, "{text}");
    let submitted: Value = serde_json::from_str(&text).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + MCP_DEADLINE;
    let finished = loop {
        let (is_error, text) = mcp.call("mesh_job_result", json!({"job_id": job_id}));
        assert!(!is_error, "{text}");
        let reply: Value = serde_json::from_str(&text).unwrap();
        if !reply["outcome"].is_null() {
            break reply;
        }
        assert!(Instant::now() < deadline, "job did not finish: {reply}");
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(finished["status"]["state"], "succeeded", "{finished}");
    assert_eq!(
        finished["outcome"]["result"]["resolved_peer"], "solo",
        "{finished}"
    );
    let after_job = status(&mut mcp);
    let peers = after_job["peers"].as_array().unwrap();
    assert!(
        !peers.iter().any(|p| p["peer_name"] == "extra"),
        "{after_job}"
    );
    assert!(peers.iter().all(|p| p["configured"] == true), "{after_job}");
    assert_eq!(after_job["peers"][0]["max_concurrent"], 7);

    // A CLI run with the edited file registers the new peer in the shared
    // blackboard; the server lists that row but marks it as not configured.
    let out = env
        .octo(&env.ws)
        .args(["status", "--json"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let shared = status(&mut mcp);
    let extra = shared["peers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|p| p["peer_name"] == "extra")
        .unwrap_or_else(|| panic!("no shared row: {shared}"))
        .clone();
    assert_eq!(extra["configured"], false, "{shared}");

    // A malformed edit is reported without echoing the file.
    fs::write(&config, format!("max_depth = {SENTINEL}\n")).unwrap();
    let broken = status(&mut mcp);
    assert_eq!(broken["config_reload_pending"], true);
    let error = broken["config_reload_error"].as_str().unwrap();
    assert!(error.contains("line 1"), "{error}");
    assert!(!broken.to_string().contains(SENTINEL), "{broken}");
    assert_eq!(broken["roles"], before["roles"]);

    mcp.shutdown();
}

/// Poll `mesh_job_result` until the job is terminal.
fn mcp_job_outcome(mcp: &mut Mcp, job_id: &str) -> Value {
    let deadline = Instant::now() + MCP_DEADLINE;
    loop {
        let (is_error, text) = mcp.call("mesh_job_result", json!({"job_id": job_id}));
        assert!(!is_error, "{text}");
        let reply: Value = serde_json::from_str(&text).unwrap();
        if !reply["outcome"].is_null() {
            return reply;
        }
        assert!(Instant::now() < deadline, "job did not finish: {reply}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

/// Poll `mesh_job_status` until the job reports `state`.
fn mcp_wait_state(mcp: &mut Mcp, job_id: &str, state: &str) {
    let deadline = Instant::now() + MCP_DEADLINE;
    loop {
        let (is_error, text) = mcp.call("mesh_job_status", json!({"job_id": job_id}));
        assert!(!is_error, "{text}");
        let status: Value = serde_json::from_str(&text).unwrap();
        if status["state"] == state {
            return;
        }
        assert!(Instant::now() < deadline, "job never {state}: {status}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn stale_mcp_server_cannot_exceed_a_reduced_peer_limit() {
    let env = Env::new();
    let config = env.ws.join("octomesh.toml");
    let original = fs::read_to_string(&config).unwrap();
    let with_limit = |limit: u32| {
        original.replace(
            "timeout_secs = 30\n",
            &format!("timeout_secs = 30\nmax_concurrent = {limit}\n"),
        )
    };
    fs::write(&config, with_limit(2)).unwrap();
    let mut mcp = env.mcp(&[]);
    // The server has loaded limit 2 once it answers.
    let (is_error, text) = mcp.call("mesh_status", json!({}));
    assert!(!is_error, "{text}");
    let status: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(status["peers"][0]["max_concurrent"], 2, "{status}");

    // The limit drops to 1 while the server still serves 2; a fresh CLI run
    // takes the only slot with a gated job.
    fs::write(&config, with_limit(1)).unwrap();
    let gated = env.submit("gate");
    mcp_wait_state(&mut mcp, &gated, "running");

    let agent =
        json!({"target": "solo", "prompt": "hello", "mode": "agent", "working_dir": env.ws});
    let (is_error, text) = mcp.call("mesh_ask", agent);
    assert!(!is_error, "{text}");
    let submitted: Value = serde_json::from_str(&text).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();

    // The server's snapshot limit (2) would admit it; the live limit (1)
    // keeps it queued while the gated job holds the slot.
    mcp_wait_state(&mut mcp, &job_id, "queued");
    let hold = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < hold {
        let (is_error, text) = mcp.call("mesh_job_status", json!({"job_id": job_id}));
        assert!(!is_error, "{text}");
        let status: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            status["state"], "queued",
            "admitted above the limit: {status}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    fs::write(env.ws.join("gate.release"), "").unwrap();
    let finished = mcp_job_outcome(&mut mcp, &job_id);
    assert_eq!(finished["status"]["state"], "succeeded", "{finished}");
    let finished = mcp_job_outcome(&mut mcp, &gated);
    assert_eq!(finished["status"]["state"], "succeeded", "{finished}");
    mcp.shutdown();
}

#[test]
fn mcp_agent_jobs_survive_removal_of_the_config_file() {
    let env = Env::new();
    let mut mcp = env.mcp(&[]);
    let (is_error, text) = mcp.call("mesh_status", json!({}));
    assert!(!is_error, "{text}");
    fs::remove_file(env.ws.join("octomesh.toml")).unwrap();

    let (is_error, text) = mcp.call("mesh_status", json!({}));
    assert!(!is_error, "{text}");
    let status: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(status["config_reload_pending"], true, "{status}");

    let quick = json!({"target": "fast", "prompt": "quick"});
    let (is_error, text) = mcp.call("mesh_ask", quick);
    assert!(!is_error, "{text}");
    assert!(text.contains("\"resolved_peer\": \"solo\""), "{text}");

    let agent =
        json!({"target": "fast", "prompt": "hello", "mode": "agent", "working_dir": env.ws});
    let (is_error, text) = mcp.call("mesh_ask", agent);
    assert!(!is_error, "{text}");
    let submitted: Value = serde_json::from_str(&text).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();
    let finished = mcp_job_outcome(&mut mcp, &job_id);
    assert_eq!(finished["status"]["state"], "succeeded", "{finished}");
    let result = &finished["outcome"]["result"];
    assert_eq!(result["resolved_peer"], "solo", "{finished}");
    assert_eq!(result["output"], "done: hello", "{finished}");
    mcp.shutdown();
}

/// The CLI-reported state of a job.
fn cli_state(env: &Env, job_id: &str) -> String {
    let out = env
        .octo(&env.ws)
        .args(["job", "status", job_id])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    status["state"].as_str().unwrap().to_owned()
}

fn cli_wait(env: &Env, job_id: &str) -> Value {
    let out = env
        .octo(&env.ws)
        .args(["job", "wait", job_id, "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stderr(&out));
    serde_json::from_slice(&out.stdout).unwrap()
}

fn signal(pid: u32, sig: &str) {
    let ok = Command::new("kill")
        .args([sig, &pid.to_string()])
        .status()
        .unwrap()
        .success();
    assert!(ok, "kill {sig} {pid}");
}

/// A child that is resumed and killed if the test fails while it is stopped.
struct Stopped(Child);

impl Drop for Stopped {
    fn drop(&mut self) {
        if self.0.try_wait().ok().flatten().is_none() {
            let _ = Command::new("kill")
                .args(["-CONT", &self.0.id().to_string()])
                .status();
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

#[test]
fn delayed_submitter_cannot_admit_above_a_lowered_peer_limit() {
    let env = Env::new();
    let config = env.ws.join("octomesh.toml");
    let original = fs::read_to_string(&config).unwrap();
    let with_limit = |limit: u32| {
        original.replace(
            "timeout_secs = 30\n",
            &format!("timeout_secs = 30\nmax_concurrent = {limit}\n"),
        )
    };
    fs::write(&config, with_limit(2)).unwrap();
    let out = env.octo(&env.ws).arg("status").output().unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let db = env.ws.join(".octomesh/state.db");
    assert!(db.is_file());

    // Hold the writer lock so the old reader blocks after reading limit 2.
    let lock = rusqlite::Connection::open(&db).unwrap();
    lock.execute_batch("BEGIN IMMEDIATE").unwrap();
    let old = env
        .octo(&env.ws)
        .args(["ask", "solo", "hello", "--mode", "agent", "--working-dir"])
        .arg(&env.ws)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let pid = old.id();
    let mut old = Stopped(old);
    // The config is read before the DB is opened: once the process holds the
    // DB open, it has loaded limit 2 and is waiting for the writer lock.
    let deadline = Instant::now() + MCP_DEADLINE;
    loop {
        let opened = fs::read_dir(format!("/proc/{pid}/fd"))
            .map(|fds| {
                fds.filter_map(Result::ok)
                    .filter_map(|fd| fs::read_link(fd.path()).ok())
                    .any(|target| target == db)
            })
            .unwrap_or(false);
        if opened {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the old reader never opened the DB"
        );
        std::thread::sleep(Duration::from_millis(10));
    }
    signal(pid, "-STOP");

    // The limit drops to 1; a fresh CLI takes the only slot.
    fs::write(&config, with_limit(1)).unwrap();
    lock.execute_batch("COMMIT").unwrap();
    drop(lock);
    let gated = env.submit("gate");
    let deadline = Instant::now() + MCP_DEADLINE;
    while cli_state(&env, &gated) != "running" {
        assert!(Instant::now() < deadline, "gated job never ran");
        std::thread::sleep(Duration::from_millis(50));
    }

    // The old reader now submits with its snapshot of limit 2. Its worker
    // must still honour the live limit 1.
    signal(pid, "-CONT");
    let mut stdout_pipe = old.0.stdout.take().unwrap();
    let mut submitted = Vec::new();
    std::io::Read::read_to_end(&mut stdout_pipe, &mut submitted).unwrap();
    let exit = old.0.wait().unwrap();
    assert!(exit.success(), "old reader failed");
    let submitted: Value = serde_json::from_slice(&submitted).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();
    let hold = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < hold {
        let state = cli_state(&env, &job_id);
        assert!(
            state == "queued",
            "admitted above the lowered limit: {state}"
        );
        std::thread::sleep(Duration::from_millis(50));
    }

    fs::write(env.ws.join("gate.release"), "").unwrap();
    assert_eq!(cli_wait(&env, &job_id)["state"], "succeeded");
    assert_eq!(cli_wait(&env, &gated)["state"], "succeeded");
}

fn wait_until(what: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + MCP_DEADLINE;
    while !done() {
        assert!(Instant::now() < deadline, "{what}");
        std::thread::sleep(Duration::from_millis(50));
    }
}

#[test]
fn callback_after_config_symlink_switch_honours_the_lowered_limit() {
    let env = Env::new();
    let mesh = |solo_limit: u32| {
        format!(
            "max_depth = 2\nadapter_runner = [\"python3\", \"-c\", '''{ADAPTER}''']\n\n\
             [roles]\nfast = [\"solo\"]\n\n\
             [peers.relay]\nadapter = \"mock\"\ntimeout_secs = 30\n\n\
             [peers.solo]\nadapter = \"mock\"\ntimeout_secs = 30\nmax_concurrent = {solo_limit}\n"
        )
    };
    let versions = env.ws.join("configs");
    fs::create_dir(&versions).unwrap();
    fs::write(versions.join("old.toml"), mesh(2)).unwrap();
    fs::write(versions.join("new.toml"), mesh(1)).unwrap();
    let selected = env.ws.join("octomesh.toml");
    fs::remove_file(&selected).unwrap();
    std::os::unix::fs::symlink("configs/old.toml", &selected).unwrap();

    // A job on another peer starts under the old config (solo limit 2) and
    // later calls back into solo with its inherited environment.
    let out = env
        .octo(&env.ws)
        .args([
            "ask",
            "relay",
            "callback",
            "--mode",
            "agent",
            "--working-dir",
        ])
        .arg(&env.ws)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let relay: Value = serde_json::from_slice(&out.stdout).unwrap();
    let relay = relay["job_id"].as_str().unwrap().to_owned();
    wait_until("relay job never ran", || {
        cli_state(&env, &relay) == "running"
    });

    // Switch the workspace symlink atomically to the lowered limit; a fresh
    // CLI run takes the only slot.
    let next = env.ws.join("octomesh.toml.next");
    std::os::unix::fs::symlink("configs/new.toml", &next).unwrap();
    fs::rename(&next, &selected).unwrap();
    let gated = env.submit("gate");
    wait_until("gated job never ran", || {
        cli_state(&env, &gated) == "running"
    });

    // The callback must read the selected path (now the new file), not the
    // retired symlink target.
    fs::write(env.ws.join("callback.go"), "").unwrap();
    let reply = env.ws.join("callback.json");
    wait_until("callback never submitted", || reply.is_file());
    let submitted: Value = serde_json::from_slice(&fs::read(&reply).unwrap()).unwrap_or_else(|e| {
        let err = fs::read_to_string(env.ws.join("callback.err")).unwrap_or_default();
        panic!("callback failed ({e}): {err}")
    });
    let callback = submitted["job_id"].as_str().unwrap().to_owned();
    let hold = Instant::now() + Duration::from_millis(1500);
    while Instant::now() < hold {
        let state = cli_state(&env, &callback);
        assert_eq!(state, "queued", "callback admitted above the lowered limit");
        std::thread::sleep(Duration::from_millis(50));
    }

    fs::write(env.ws.join("gate.release"), "").unwrap();
    assert_eq!(cli_wait(&env, &gated)["state"], "succeeded");
    assert_eq!(cli_wait(&env, &callback)["state"], "succeeded");
    assert_eq!(cli_wait(&env, &relay)["state"], "succeeded");
}

#[test]
fn one_shot_config_stream_does_not_hold_the_writer_lock() {
    let env = Env::new();
    let fifo = env.ws.join("config.fifo");
    let made = Command::new("mkfifo").arg(&fifo).status().unwrap();
    assert!(made.success());
    let db = env.ws.join("stream.db");
    // Create the blackboard first so the second connection has a target.
    let out = env
        .octo(&env.ws)
        .args(["--db", db.to_str().unwrap(), "status"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));

    let config = fs::read(env.ws.join("octomesh.toml")).unwrap();
    let child = env
        .octo(&env.ws)
        .args(["--config", fifo.to_str().unwrap()])
        .args(["--db", db.to_str().unwrap(), "ask", "solo", "hello"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child = Stopped(child);
    // Exactly one writer: opening the FIFO blocks until the CLI reads it.
    let writer = std::thread::spawn(move || fs::write(&fifo, config).unwrap());
    let deadline = Instant::now() + MCP_DEADLINE;
    let exit = loop {
        if let Some(exit) = child.0.try_wait().unwrap() {
            break exit;
        }
        assert!(
            Instant::now() < deadline,
            "the CLI blocked re-reading the config stream"
        );
        std::thread::sleep(Duration::from_millis(20));
    };
    writer.join().unwrap();
    let mut out = String::new();
    std::io::Read::read_to_string(&mut child.0.stdout.take().unwrap(), &mut out).unwrap();
    assert!(exit.success(), "{out}");
    assert!(out.contains("done: hello"), "{out}");

    // An independent connection can still take the writer lock.
    let conn = rusqlite::Connection::open(&db).unwrap();
    conn.busy_timeout(Duration::from_millis(500)).unwrap();
    conn.execute_batch("BEGIN IMMEDIATE; COMMIT;").unwrap();
}

#[test]
fn detached_job_runs_in_an_inherited_non_utf8_runner_dir() {
    use std::os::unix::ffi::OsStrExt;
    let env = Env::new();
    let mut raw = env.ws.as_os_str().as_bytes().to_vec();
    raw.extend_from_slice(b"/runner-\xff\xfe");
    let runner = PathBuf::from(std::ffi::OsStr::from_bytes(&raw));
    fs::create_dir(&runner).unwrap();

    // A nested request inherits the caller's runner directory.
    let out = env
        .octo(&env.ws)
        .env("OCTOMESH_DEPTH", "0")
        .env("OCTOMESH_RUNNER_DIR", &runner)
        .args(["ask", "solo", "where", "--mode", "agent", "--working-dir"])
        .arg(&env.ws)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let submitted: Value = serde_json::from_slice(&out.stdout).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap();
    let finished = cli_wait(&env, job_id);
    assert_eq!(finished["state"], "succeeded", "{finished}");
    assert!(runner.join("ran_here").is_file(), "adapter ran elsewhere");
    assert!(!env.ws.join("ran_here").exists());
}

/// Run `cmd`, feeding `bytes` once to the named pipe `fifo`. If the CLI never
/// opens the pipe, the blocked writer is released after the CLI exits, so a
/// regression fails the test instead of hanging it.
fn run_with_fifo_config(mut cmd: Command, fifo: &Path, bytes: Vec<u8>) -> Output {
    let child = cmd
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut child = Stopped(child);
    let path = fifo.to_owned();
    let writer = std::thread::spawn(move || fs::write(&path, bytes));
    let deadline = Instant::now() + MCP_DEADLINE;
    while child.0.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "the CLI blocked on the config stream"
        );
        std::thread::sleep(Duration::from_millis(20));
    }
    if writer.is_finished() {
        writer.join().unwrap().unwrap();
    } else {
        use std::os::unix::fs::OpenOptionsExt;
        // Unblock the writer's open; the CLI did not consume the stream.
        let _reader = fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(fifo)
            .unwrap();
        let _ = writer.join();
    }
    let mut out = Output {
        status: child.0.wait().unwrap(),
        stdout: Vec::new(),
        stderr: Vec::new(),
    };
    std::io::Read::read_to_end(&mut child.0.stdout.take().unwrap(), &mut out.stdout).unwrap();
    std::io::Read::read_to_end(&mut child.0.stderr.take().unwrap(), &mut out.stderr).unwrap();
    out
}

fn mkfifo(path: &Path) {
    let made = Command::new("mkfifo").arg(path).status().unwrap();
    assert!(made.success(), "mkfifo {}", path.display());
}

#[test]
fn implicit_config_stream_is_selected_before_an_ancestor_or_nothing() {
    let env = Env::new();
    // The ancestor mesh only knows `solo`; the stream in the subdirectory is
    // a different mesh that only knows `streamed`.
    let sub = env.ws.join("sub");
    fs::create_dir(&sub).unwrap();
    let stream_mesh = env.ws.join("stream-mesh.toml");
    write_config(&stream_mesh, "streamed");
    let stream_bytes = fs::read(&stream_mesh).unwrap();
    let ancestor_before = fs::read(env.ws.join("octomesh.toml")).unwrap();
    let fifo = sub.join("octomesh.toml");
    mkfifo(&fifo);

    let mut cmd = env.octo(&sub);
    cmd.args(["ask", "streamed", "hello"]);
    let out = run_with_fifo_config(cmd, &fifo, stream_bytes.clone());
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(stdout(&out).contains("done: hello"), "{}", stdout(&out));
    // The cwd stream selected the cwd workspace store.
    let sub_db = sub.join(".octomesh/state.db");
    assert!(sub_db.is_file());
    assert!(
        !env.ws.join(".octomesh/state.db").exists(),
        "ancestor store touched"
    );
    assert_eq!(
        fs::read(env.ws.join("octomesh.toml")).unwrap(),
        ancestor_before
    );

    let mut cmd = env.octo(&sub);
    cmd.args(["status", "--json"]);
    let out = run_with_fifo_config(cmd, &fifo, stream_bytes.clone());
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "cwd", "{status}");
    assert_eq!(status["config"], fifo.to_str().unwrap(), "{status}");

    // A stream in a global config directory is selected the same way.
    let global = env.home.join(".octomesh");
    fs::create_dir_all(&global).unwrap();
    let global_fifo = global.join("octomesh.toml");
    mkfifo(&global_fifo);
    let mut cmd = env.octo(&env.home);
    cmd.args(["status", "--json"]);
    let out = run_with_fifo_config(cmd, &global_fifo, stream_bytes);
    assert!(out.status.success(), "{}", stderr(&out));
    let status: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(status["config_source"], "global", "{status}");
    assert_eq!(status["config"], global_fifo.to_str().unwrap(), "{status}");
}

#[test]
fn detached_job_and_callback_keep_a_non_utf8_config_alias() {
    use std::ffi::OsString;
    use std::os::unix::ffi::OsStringExt;
    let env = Env::new();
    // A non-UTF-8 symlink alias of a UTF-8-named config in which `relay`
    // calls back into `solo`.
    fs::write(
        env.ws.join("mesh.toml"),
        format!(
            "max_depth = 2\nadapter_runner = [\"python3\", \"-c\", '''{ADAPTER}''']\n\n\
             [roles]\nfast = [\"solo\"]\n\n\
             [peers.relay]\nadapter = \"mock\"\ntimeout_secs = 30\n\n\
             [peers.solo]\nadapter = \"mock\"\ntimeout_secs = 30\n"
        ),
    )
    .unwrap();
    let alias = env.ws.join(OsString::from_vec(b"al\xffias.toml".to_vec()));
    std::os::unix::fs::symlink("mesh.toml", &alias).unwrap();
    // Let the callback and the nested gate run straight through.
    fs::write(env.ws.join("callback.go"), "").unwrap();
    fs::write(env.ws.join("gate.release"), "").unwrap();

    let out = env
        .octo(&env.ws)
        .arg("--config")
        .arg(&alias)
        .args([
            "ask",
            "relay",
            "callback",
            "--mode",
            "agent",
            "--working-dir",
        ])
        .arg(&env.ws)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let submitted: Value = serde_json::from_slice(&out.stdout).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();
    assert_eq!(cli_wait(&env, &job_id)["state"], "succeeded");

    // The nested callback inherits the alias in `OCTOMESH_CONFIG`; a lossy
    // copy would name a file that does not exist.
    let reply = env.ws.join("callback.json");
    wait_until("callback never submitted", || reply.is_file());
    let nested: Value = serde_json::from_slice(&fs::read(&reply).unwrap()).unwrap_or_else(|e| {
        let err = fs::read_to_string(env.ws.join("callback.err")).unwrap_or_default();
        panic!("callback failed ({e}): {err}")
    });
    let nested = nested["job_id"]
        .as_str()
        .unwrap_or_else(|| panic!("callback was not submitted: {nested}"))
        .to_owned();
    assert_eq!(cli_wait(&env, &nested)["state"], "succeeded");
}

/// Fake vendor CLI for the shipped Claude adapter. It records the
/// `OCTOMESH_CONFIG` bytes it received and, for a `callback` prompt, calls
/// back into `solo` with its inherited environment.
const FAKE_VENDOR: &str = r#"#!/usr/bin/env python3
import os, pathlib, subprocess, sys
prompt = sys.argv[2]
wd = pathlib.Path.cwd()
if "callback" in prompt:
    (wd / "vendor_config.bin").write_bytes(os.environb[b"OCTOMESH_CONFIG"])
    out = subprocess.run(
        [os.environ["OCTOMESH_BIN"], "ask", "solo", "nested", "--mode", "agent",
         "--working-dir", str(wd)],
        capture_output=True,
    )
    (wd / "callback.err").write_bytes(out.stderr)
    (wd / "callback.json").write_bytes(out.stdout)
    if out.returncode != 0:
        sys.stderr.write("callback failed")
        sys.exit(1)
print("done")
"#;

#[test]
fn shipped_adapter_passes_a_non_utf8_config_alias_to_the_vendor() {
    use std::ffi::OsString;
    use std::os::unix::ffi::{OsStrExt, OsStringExt};
    use std::os::unix::fs::PermissionsExt;
    let env = Env::new();
    let adapters = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../adapters")
        .canonicalize()
        .unwrap();
    let vendor = env.ws.join("fake-claude");
    fs::write(&vendor, FAKE_VENDOR).unwrap();
    fs::set_permissions(&vendor, fs::Permissions::from_mode(0o755)).unwrap();
    let (adapters, vendor) = (adapters.to_str().unwrap(), vendor.to_str().unwrap());
    fs::write(
        env.ws.join("mesh.toml"),
        format!(
            "max_depth = 2\n\
             adapter_runner = ['env', 'PYTHONPATH={adapters}', 'python3', '-m', \
             'octomesh_adapters.runner']\n\n\
             [roles]\nfast = [\"solo\"]\n\n\
             [peers.relay]\nadapter = \"claude\"\ncommand = '{vendor}'\ntimeout_secs = 30\n\n\
             [peers.solo]\nadapter = \"claude\"\ncommand = '{vendor}'\ntimeout_secs = 30\n"
        ),
    )
    .unwrap();
    let alias = env.ws.join(OsString::from_vec(b"al\xffias.toml".to_vec()));
    std::os::unix::fs::symlink("mesh.toml", &alias).unwrap();

    let out = env
        .octo(&env.ws)
        .arg("--config")
        .arg(&alias)
        .args([
            "ask",
            "relay",
            "callback",
            "--mode",
            "agent",
            "--working-dir",
        ])
        .arg(&env.ws)
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stderr(&out));
    let submitted: Value = serde_json::from_slice(&out.stdout).unwrap();
    let job_id = submitted["job_id"].as_str().unwrap().to_owned();
    // Before the fix the nested CLI read a lossy path, failed with
    // `invalid_config`, and `job wait` exited 5.
    assert_eq!(cli_wait(&env, &job_id)["state"], "succeeded");

    // The vendor process sees the selected alias byte for byte, not a lossy copy.
    assert_eq!(
        fs::read(env.ws.join("vendor_config.bin")).unwrap(),
        alias.as_os_str().as_bytes()
    );
    let nested: Value =
        serde_json::from_slice(&fs::read(env.ws.join("callback.json")).unwrap()).unwrap();
    let nested = nested["job_id"].as_str().unwrap().to_owned();
    assert_eq!(cli_wait(&env, &nested)["state"], "succeeded");
}

#[test]
fn closed_stdout_keeps_the_chosen_exit_status() {
    let env = Env::new();
    let closed = |cmd: &mut Command| -> Output {
        let (reader, writer) = std::io::pipe().unwrap();
        drop(reader);
        let child = cmd.stdout(writer).stderr(Stdio::piped()).spawn().unwrap();
        child.wait_with_output().unwrap()
    };
    let check = |out: &Output, exit: i32| {
        let err = stderr(out);
        assert_eq!(out.status.code(), Some(exit), "{err}");
        assert!(!err.contains("panicked"), "{err}");
        assert_eq!(err.matches("could not write to stdout").count(), 1, "{err}");
    };

    check(&closed(env.octo(&env.ws).args(["job", "status", "bad"])), 3);
    check(
        &closed(
            env.octo(&env.ws)
                .args(["ask", "solo", "task", "--mode", "bad"]),
        ),
        2,
    );

    let ok = env.submit("hello");
    let failed = env.submit("fail");
    let gated = env.submit("gate");
    for (id, timeout, exit) in [(&ok, "60", 0), (&failed, "60", 5), (&gated, "1", 124)] {
        let out = closed(env.octo(&env.ws).args([
            "job",
            "wait",
            id,
            "--interval",
            "50",
            "--timeout",
            timeout,
        ]));
        check(&out, exit);
    }
    fs::write(env.ws.join("gate.release"), "").unwrap();
    assert_eq!(cli_wait(&env, &gated)["state"], "succeeded");
}

#[test]
fn mcp_reports_a_regular_config_replaced_by_a_stream() {
    let env = Env::new();
    let config = env.ws.join("octomesh.toml");
    let mut mcp = env.mcp(&[]);
    let (is_error, text) = mcp.call("mesh_status", json!({}));
    assert!(!is_error, "{text}");
    let before: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(before["config_reload_pending"], false, "{before}");

    // Replace the file atomically with a FIFO that has no writer.
    let next = env.ws.join("octomesh.toml.next");
    mkfifo(&next);
    fs::rename(&next, &config).unwrap();
    let (is_error, text) = mcp.call("mesh_status", json!({}));
    assert!(!is_error, "{text}");
    let after: Value = serde_json::from_str(&text).unwrap();
    assert_eq!(after["config_reload_pending"], true, "{after}");
    let error = after["config_reload_error"].as_str().unwrap();
    assert!(error.contains("no longer a regular file"), "{error}");
    assert!(error.contains("octomesh.toml"), "{error}");
    assert_eq!(after["roles"], before["roles"], "{after}");
    mcp.shutdown();
}
