//! `run`, `resume` and `fork --receipt FILE` write one
//! `agent-delegate-launch-receipt/1` object: the run they launched, or the
//! kind of refusal that stopped them, so a program starting them never reads
//! their human output.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const SESSION: &str = "50000000-0000-4000-8000-000000000001";

/// Answers a route, or under `ROUTING_REFUSE=1` refuses with routing's
/// payload on its last stderr line.
const ROUTING: &str = r#"#!/bin/sh
if [ "${ROUTING_REFUSE:-0}" = 1 ]; then
  echo 'agent-routing: refused: the pool does not serve that model' >&2
  printf '%s\n' '{"schema":"agent-routing-refusal/1","kind":"pool","message":"the pool does not serve that model","model":"fixture-model","plan":"fixture-plan"}' >&2
  exit 3
fi
printf '%s\n' '{"backend":"claude","effort":"low","model":"fixture-model","profile":"explore","provider":"fixture-provider","route_version":"fixture-v1","stability":"stable"}'
"#;

const CLAUDE: &str = r#"#!/bin/sh
IFS= read -r first || true
printf '%s\n' '{"type":"system","subtype":"init","session_id":"SESSION"}' '{"type":"result","result":"done"}'
"#;

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/launch-receipt-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        for dir in [&bin, &state, &repo] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        executable::write_executable(&bin.join("claude"), CLAUDE.replace("SESSION", SESSION));
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "Reply with one word.\n").unwrap();
        Self {
            root,
            bin,
            state,
            repo,
            brief,
        }
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        for variable in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
            "T3CODE_THREAD_ID",
        ] {
            command.env_remove(variable);
        }
        command
    }

    fn receipt_path(&self, name: &str) -> PathBuf {
        self.root.join(format!("{name}.receipt.json"))
    }

    fn run(&self, receipt: &Path, extra: &[&str]) -> Command {
        let mut command = self.command();
        command
            .args(["run", "--profile", "explore", "--backend", "claude"])
            .arg("--repo")
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .arg("--receipt")
            .arg(receipt)
            .args(extra);
        command
    }

    fn wait(&self, handle: &str) {
        let output = self
            .command()
            .args(["wait", handle, "--timeout", "20"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }

    fn wait_for_session(&self, handle: &str) {
        let meta = self
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let value: Value = serde_json::from_slice(&fs::read(&meta).unwrap()).unwrap();
            if !value["session_id"].is_null() {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "{handle} never recorded a session"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn receipt(path: &Path) -> Value {
    serde_json::from_slice(&fs::read(path).unwrap()).unwrap()
}

fn printed_handle(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap_or_else(|| panic!("no handle in {output:?}"))
        .trim()
        .to_owned()
}

/// Claim: a launched run, its resume and its fork each write a receipt
/// naming the handle the command printed and the route it recorded, with no
/// Arc dispatch event when none was asked for. Rejects a receipt that is
/// absent, names another run, or lacks the route.
#[test]
fn a_launch_its_resume_and_its_fork_write_receipts_naming_their_runs() {
    let fixture = Fixture::new();
    let path = fixture.receipt_path("run");
    let output = fixture.run(&path, &[]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let handle = printed_handle(&output);
    let written = receipt(&path);
    assert_eq!(written["schema"], "agent-delegate-launch-receipt/1");
    assert_eq!(written["outcome"], "launched");
    assert_eq!(written["handle"], handle.as_str());
    assert_eq!(written["route"]["model"], "fixture-model");
    assert_eq!(written["route"]["route_version"], "fixture-v1");
    assert!(written["arc_dispatch_event"].is_null(), "{written}");

    fixture.wait_for_session(&handle);
    fixture.wait(&handle);
    let resumed = fixture.receipt_path("resume");
    let output = fixture
        .command()
        .arg("resume")
        .arg(&handle)
        .arg("--brief")
        .arg(&fixture.brief)
        .arg("--receipt")
        .arg(&resumed)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let written = receipt(&resumed);
    assert_eq!(written["outcome"], "launched");
    assert_eq!(written["handle"], printed_handle(&output).as_str());
    assert_ne!(written["handle"], handle.as_str());
    fixture.wait(written["handle"].as_str().unwrap());

    let forked = fixture.receipt_path("fork");
    let output = fixture
        .command()
        .arg("fork")
        .arg(&handle)
        .arg("--brief")
        .arg(&fixture.brief)
        .arg("--receipt")
        .arg(&forked)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let written = receipt(&forked);
    assert_eq!(written["outcome"], "launched");
    assert_eq!(written["handle"], printed_handle(&output).as_str());
    assert_eq!(written["route"]["model"], "fixture-model");
    fixture.wait(written["handle"].as_str().unwrap());
}

/// Claim: each refusal is told apart by its kind: routing's refusal carries
/// routing's own payload, memory admission, an unparsable command line, and
/// any other failure; each message is what the command printed. Rejects one
/// kind for every failure, a routing refusal without its payload, and a
/// malformed command line that writes nothing.
#[test]
fn refusals_name_their_kind_and_routing_keeps_its_payload() {
    let fixture = Fixture::new();

    let path = fixture.receipt_path("routing");
    let output = fixture
        .run(&path, &[])
        .env("ROUTING_REFUSE", "1")
        .output()
        .unwrap();
    assert!(!output.status.success());
    let written = receipt(&path);
    assert_eq!(written["outcome"], "refused");
    assert_eq!(written["kind"], "routing", "{written}");
    assert_eq!(written["refusal"]["schema"], "agent-routing-refusal/1");
    assert_eq!(written["refusal"]["plan"], "fixture-plan");
    let message = written["message"].as_str().unwrap();
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(message),
        "{message} / {output:?}"
    );

    let meminfo = fixture.root.join("meminfo");
    fs::write(
        &meminfo,
        "MemTotal:       33554432 kB\nMemFree:        2097152 kB\nMemAvailable:   4194304 kB\n",
    )
    .unwrap();
    let path = fixture.receipt_path("memory");
    let output = fixture
        .run(&path, &["--no-wait", "--memory-max", "64M"])
        .env("AGENT_DELEGATE_MEMINFO", &meminfo)
        .output()
        .unwrap();
    assert!(!output.status.success());
    let written = receipt(&path);
    assert_eq!(written["kind"], "memory-admission", "{written}");
    assert!(written["message"]
        .as_str()
        .unwrap()
        .contains("memory admission refused"));
    assert!(written["refusal"].is_null());

    let path = fixture.receipt_path("arguments");
    let output = fixture.run(&path, &["--no-such-flag"]).output().unwrap();
    assert_eq!(output.status.code(), Some(2));
    let written = receipt(&path);
    assert_eq!(written["kind"], "invalid-arguments", "{written}");
    assert!(written["message"]
        .as_str()
        .unwrap()
        .contains("--no-such-flag"));

    let path = fixture.receipt_path("failed");
    let output = fixture
        .command()
        .args(["run", "--profile", "explore", "--backend", "claude"])
        .arg("--repo")
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(fixture.root.join("missing-brief.md"))
        .arg("--receipt")
        .arg(&path)
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert_eq!(receipt(&path)["kind"], "launch-failed");
}

/// Claim: a receipt that cannot be written once the run has started fails
/// the command, saying so and naming the run, and no refusal is written in
/// its place; a written launch receipt carries a warnings list. Rejects a
/// launch that succeeds without its receipt, or reports a started run as
/// refused.
#[test]
fn an_unwritable_receipt_fails_the_launch_and_names_the_run() {
    let fixture = Fixture::new();
    let path = fixture.receipt_path("blocked");
    fs::create_dir_all(path.join("occupied")).unwrap();
    let output = fixture.run(&path, &[]).output().unwrap();
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{output:?}");
    assert!(stderr.contains("launch receipt"), "{stderr}");
    let runs: Vec<_> = fs::read_dir(fixture.state.join("agent-delegate/runs"))
        .unwrap()
        .flatten()
        .map(|entry| entry.file_name().to_string_lossy().into_owned())
        .collect();
    let [handle] = <[String; 1]>::try_from(runs).unwrap();
    assert!(stderr.contains(&handle), "{stderr}");
    assert!(path.is_dir(), "a refusal replaced the occupied path");
    fixture.wait(&handle);

    let path = fixture.receipt_path("written");
    let output = fixture.run(&path, &[]).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    let written = receipt(&path);
    assert_eq!(written["warnings"], serde_json::json!([]), "{written}");
    fixture.wait(&printed_handle(&output));
}
