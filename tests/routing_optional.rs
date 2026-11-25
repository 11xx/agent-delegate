//! agent-delegate with and without agent-routing installed.
//!
//! Every command runs with a `PATH` holding no `agent-routing` but the one a
//! test installs, and a configuration home of its own. The fake Claude
//! records the argv it was started with, one JSON array per launch.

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

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const SESSION: &str = "60000000-0000-4000-8000-000000000001";

const CLAUDE: &str = r#"#!/usr/bin/env python3
import json, os, sys
with open(os.environ['BACKEND_CALLS'], 'a') as log:
    log.write(json.dumps(sys.argv[1:]) + '\n')
sys.stdin.readline()
print(json.dumps({'type': 'system', 'subtype': 'init', 'session_id': 'SESSION'}), flush=True)
print(json.dumps({'type': 'result', 'session_id': 'SESSION', 'result': 'done'}), flush=True)
"#;

/// A routing command that records each call and answers a resolved route.
const ROUTING: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$ROUTING_CALLS"
printf '%s\n' '{"backend":"claude","effort":"low","model":"routed-model","profile":"implement","provider":"fixture-provider","route_version":"fixture-v1","stability":"stable"}'
"#;

/// An `arc` that records each argument on its own line and answers a
/// dispatch with an event id.
const ARC: &str = r#"#!/bin/sh
for argument in "$@"; do printf '%s\n' "$argument"; done >> "$ARC_CALLS"
printf -- '--\n' >> "$ARC_CALLS"
case "$2" in
  dispatch) echo "recorded event id: 01DISPATCH" ;;
  bind) echo 01BIND ;;
esac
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
            "target/routing-optional-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        for dir in [&bin, &state, &repo, &root.join("config/agent-delegate")] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(&bin.join("claude"), CLAUDE.replace("SESSION", SESSION));
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(&bin.join("arc"), ARC);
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

    /// Install a routing command with `body` as its script.
    fn install_routing(&self, body: &str) {
        executable::write_executable(&self.bin.join("agent-routing"), body);
    }

    fn configure(&self, json: &str) {
        fs::write(self.root.join("config/agent-delegate/config.json"), json).unwrap();
    }

    /// The fixture's `bin`, then every inherited `PATH` directory that holds
    /// no `agent-routing`.
    fn path(&self) -> OsString {
        let inherited = std::env::var_os("PATH").unwrap_or_default();
        let kept = std::env::split_paths(&inherited)
            .filter(|dir| fs::symlink_metadata(dir.join("agent-routing")).is_err());
        std::env::join_paths(std::iter::once(self.bin.clone()).chain(kept)).unwrap()
    }

    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", self.path())
            .env("HOME", &self.root)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("BACKEND_CALLS", self.root.join("backend-calls"))
            .env("ROUTING_CALLS", self.root.join("routing-calls"))
            .env("ARC_CALLS", self.root.join("arc-calls"))
            .env_remove("AGENT_DELEGATE_ROUTING")
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        for variable in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
            "T3CODE_THREAD_ID",
            "ARC_HARNESS",
            "ARC_SESSION",
        ] {
            command.env_remove(variable);
        }
        command
    }

    fn run(&self, extra: &[&str]) -> Output {
        self.command()
            .args(["run", "--profile", "implement", "--backend", "claude"])
            .arg("--repo")
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(extra)
            .output()
            .unwrap()
    }

    fn launched(&self, output: &Output) -> String {
        assert!(
            output.status.success(),
            "launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let handle = stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap_or_else(|| panic!("no handle in {stdout}"))
            .to_owned();
        let waited = self
            .command()
            .args(["wait", &handle, "--timeout", "30"])
            .output()
            .unwrap();
        assert!(waited.status.success(), "{waited:?}");
        handle
    }

    fn refused(&self, output: &Output) -> String {
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success(), "expected a refusal: {stderr}");
        assert!(self.backend_calls().is_empty(), "the backend ran: {stderr}");
        stderr
    }

    fn backend_calls(&self) -> Vec<Vec<String>> {
        fs::read_to_string(self.root.join("backend-calls"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn routing_calls(&self) -> String {
        fs::read_to_string(self.root.join("routing-calls")).unwrap_or_default()
    }

    fn json(&self, args: &[&str]) -> Value {
        let output = self.command().args(args).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn events(&self, handle: &str) -> Vec<Value> {
        fs::read_to_string(
            self.state
                .join("agent-delegate/runs")
                .join(handle)
                .join("events.jsonl"),
        )
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn pair(argv: &[String], flag: &str) -> Option<String> {
    argv.windows(2)
        .find(|window| window[0] == flag)
        .map(|window| window[1].clone())
}

/// Claim: without agent-routing, a named model and effort reach the
/// backend's argv exactly as given. Rejects a launch that refuses because
/// no routing answered, or that rewrites or drops the named values.
#[test]
fn absent_routing_passes_a_named_model_and_effort_verbatim() {
    let fixture = Fixture::new();
    fixture.launched(&fixture.run(&["--model", "fixture-model-x", "--effort", "high"]));
    let calls = fixture.backend_calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert_eq!(
        pair(&calls[0], "--model").as_deref(),
        Some("fixture-model-x")
    );
    assert_eq!(pair(&calls[0], "--effort").as_deref(), Some("high"));
}

/// Claim: without agent-routing and with no model named, the backend runs
/// its own default. Rejects an argv carrying a model or effort nobody
/// named, an empty one included.
#[test]
fn absent_routing_runs_the_backend_default_when_no_model_is_named() {
    let fixture = Fixture::new();
    fixture.launched(&fixture.run(&[]));
    let calls = fixture.backend_calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(
        !calls[0]
            .iter()
            .any(|arg| arg == "--model" || arg == "--effort" || arg.is_empty()),
        "{:?}",
        calls[0]
    );
}

/// Claim: a variant names a route only routing resolves, so without routing
/// it is refused, naming why. Rejects a variant silently dropped.
#[test]
fn absent_routing_refuses_a_variant() {
    let fixture = Fixture::new();
    let stderr = fixture.refused(&fixture.run(&["--variant", "fixture-variant"]));
    assert!(
        stderr.contains("--variant") && stderr.contains("agent-routing is not on PATH"),
        "{stderr}"
    );
    let stderr = fixture.refused(
        &fixture
            .command()
            .args([
                "run",
                "--profile",
                "implement:fixture-variant",
                "--backend",
                "claude",
            ])
            .arg("--repo")
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .output()
            .unwrap(),
    );
    assert!(stderr.contains("variant"), "{stderr}");
}

/// Claim: routing that is installed but fails, answers garbage, or cannot
/// run is still routing: the launch refuses under `auto`. Rejects a broken
/// install read as an absent one, which would launch unvalidated.
#[test]
fn present_but_broken_routing_still_refuses_under_auto() {
    for (name, body) in [
        ("failing", "#!/bin/sh\necho 'routing broke' >&2\nexit 2\n"),
        ("garbage", "#!/bin/sh\necho 'not a route'\n"),
        (
            "partial",
            "#!/bin/sh\necho '{\"backend\":\"claude\",\"profile\":\"implement\"}'\n",
        ),
    ] {
        let fixture = Fixture::new();
        fixture.install_routing(body);
        let stderr = fixture.refused(&fixture.run(&[]));
        assert!(stderr.contains("agent-routing"), "{name}: {stderr}");
    }
    let fixture = Fixture::new();
    fs::write(fixture.bin.join("agent-routing"), "#!/bin/sh\nexit 0\n").unwrap();
    let stderr = fixture.refused(&fixture.run(&[]));
    assert!(stderr.contains("agent-routing"), "not executable: {stderr}");
    let fixture = Fixture::new();
    std::os::unix::fs::symlink(
        fixture.root.join("missing"),
        fixture.bin.join("agent-routing"),
    )
    .unwrap();
    let stderr = fixture.refused(&fixture.run(&[]));
    assert!(stderr.contains("agent-routing"), "dangling: {stderr}");
}

/// Claim: under `required`, a missing agent-routing refuses and names the
/// setting and where it was set. Rejects a required guard dropped by a
/// broken PATH.
#[test]
fn required_routing_refuses_when_absent_and_names_the_setting() {
    let fixture = Fixture::new();
    fixture.configure(r#"{"routing":"required"}"#);
    let stderr = fixture.refused(&fixture.run(&[]));
    assert!(
        stderr.contains("routing is required (routing = required in")
            && stderr.contains("config.json")
            && stderr.contains("agent-routing is not on PATH"),
        "{stderr}"
    );
    let fixture = Fixture::new();
    let stderr = fixture.refused(&fixture.run(&["--routing", "required"]));
    assert!(
        stderr.contains("routing is required (--routing required)"),
        "{stderr}"
    );
}

/// Claim: under `off`, routing on PATH is never run, from the flag or from
/// the configuration file, and the run launches unrouted. Rejects a
/// setting that still asks routing.
#[test]
fn off_never_invokes_routing_that_is_present() {
    let fixture = Fixture::new();
    fixture.install_routing(ROUTING);
    let handle =
        fixture.launched(&fixture.run(&["--routing", "off", "--model", "fixture-model-x"]));
    assert_eq!(fixture.routing_calls(), "", "routing was asked");
    let status = fixture.json(&["status", &handle, "--json"]);
    assert_eq!(status["route"]["in_force"]["unrouted"]["cause"], "off");

    let fixture = Fixture::new();
    fixture.install_routing(ROUTING);
    fixture.configure(r#"{"routing":"off"}"#);
    fixture.launched(&fixture.run(&[]));
    assert_eq!(fixture.routing_calls(), "", "routing was asked");

    // `auto`, the default, asks the same routing.
    let fixture = Fixture::new();
    fixture.install_routing(ROUTING);
    fixture.launched(&fixture.run(&[]));
    assert!(fixture.routing_calls().contains("resolve implement"));
    assert_eq!(
        pair(&fixture.backend_calls()[0], "--model").as_deref(),
        Some("routed-model")
    );
}

/// Claim: an unrouted run says so in its launch receipt, its dispatch
/// event, `status --json`, `list --json` and its Arc dispatch, and none
/// carries a model, effort, provider, routing version or stability the
/// caller did not give. Rejects a record that reads as a resolved route.
#[test]
fn an_unrouted_run_is_recorded_as_unrouted_everywhere() {
    let fixture = Fixture::new();
    let receipt = fixture.root.join("receipt.json");
    let output = fixture.run(&[
        "--receipt",
        receipt.to_str().unwrap(),
        "--arc",
        "--change",
        "fixture-change",
    ]);
    let handle = fixture.launched(&output);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("route: unrouted (agent-routing is not on PATH): model=backend default"),
        "{stdout}"
    );

    let receipt: Value = serde_json::from_str(&fs::read_to_string(&receipt).unwrap()).unwrap();
    let dispatched = fixture
        .events(&handle)
        .into_iter()
        .find(|event| event["kind"] == "dispatched")
        .expect("a dispatch event");
    let status = fixture.json(&["status", &handle, "--json"]);
    for (surface, route) in [
        ("receipt", &receipt["route"]),
        ("dispatch event", &dispatched["data"]["route"]),
        ("status", &status["route"]["in_force"]),
    ] {
        assert_eq!(route["selection_kind"], "unrouted", "{surface}: {route}");
        assert_eq!(route["unrouted"]["cause"], "absent", "{surface}: {route}");
        assert_eq!(
            route["unrouted"]["backend_default"],
            serde_json::json!(["model", "effort", "provider"]),
            "{surface}: {route}"
        );
        for field in ["model", "effort", "provider", "route_version", "stability"] {
            assert!(
                route.get(field).is_none(),
                "{surface} invents {field}: {route}"
            );
        }
    }

    let listed = fixture.json(&["list", "--json"]);
    let listed = listed
        .as_array()
        .or_else(|| listed["runs"].as_array())
        .expect("a run list")
        .iter()
        .find(|run| run["handle"] == handle.as_str())
        .expect("the run is listed")
        .clone();
    assert_eq!(listed["selection_kind"], "unrouted", "{listed}");
    assert!(listed.get("model").is_none(), "{listed}");

    let arc = fs::read_to_string(fixture.root.join("arc-calls")).unwrap();
    assert!(
        arc.contains("--route\nunrouted backend-default#backend-default via claude\n"),
        "{arc}"
    );
}

/// Claim: an unrouted review records that nothing assessed its
/// independence, and why. Rejects an unrouted review read as an
/// independent one, or one whose status says nothing about it.
#[test]
fn an_unrouted_review_records_no_independence_claim() {
    let fixture = Fixture::new();
    let handle = fixture.launched(
        &fixture
            .command()
            .args(["run", "--profile", "review", "--backend", "claude"])
            .args(["--author", "fixture-author#high"])
            .arg("--repo")
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .output()
            .unwrap(),
    );
    let status = fixture.json(&["status", &handle, "--json"]);
    let review = &status["signals"]["review"];
    assert_eq!(review["independence"], "unassessed", "{status}");
    assert_eq!(review["author"], "fixture-author#high", "{status}");
    assert!(
        review["reason"]
            .as_str()
            .is_some_and(|reason| reason.contains("no routing assessed")),
        "{review}"
    );
    let text = fixture
        .command()
        .args(["status", &handle])
        .output()
        .unwrap();
    let text = String::from_utf8_lossy(&text.stdout);
    assert!(
        text.contains("review: author=fixture-author#high independence=unassessed"),
        "{text}"
    );
}

/// Claim: an unrouted follow-up keeps the run's own values and takes a
/// newly named one, refuses a variant, and is refused once routing is on
/// PATH. Rejects a resume that loses the run's model, or one that runs
/// unvalidated values under routing.
#[test]
fn an_unrouted_resume_keeps_the_runs_values_and_takes_named_ones() {
    let fixture = Fixture::new();
    let handle =
        fixture.launched(&fixture.run(&["--model", "fixture-model-x", "--effort", "high"]));
    let resume = |extra: &[&str]| {
        fixture
            .command()
            .args(["resume", &handle, "--brief"])
            .arg(&fixture.brief)
            .args(extra)
            .output()
            .unwrap()
    };
    fixture.launched(&resume(&["--effort", "low"]));
    let calls = fixture.backend_calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    assert_eq!(
        pair(&calls[1], "--model").as_deref(),
        Some("fixture-model-x")
    );
    assert_eq!(pair(&calls[1], "--effort").as_deref(), Some("low"));
    assert_eq!(pair(&calls[1], "--resume").as_deref(), Some(SESSION));

    let output = resume(&["--variant", "fixture-variant"]);
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("unrouted"));

    fixture.install_routing(ROUTING);
    let output = resume(&[]);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{stderr}");
    assert!(stderr.contains("launched unrouted"), "{stderr}");
    assert_eq!(fixture.routing_calls(), "", "routing was asked");
    assert_eq!(fixture.backend_calls().len(), 2);
}
