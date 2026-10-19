//! The memory scope's helper is the binary that launched the run. The helper
//! rewrites `meta.json`, so a different `agent-delegate` on PATH, such as an
//! older installed one, must never run as the helper and drop fields it does
//! not know from the record.
//!
//! The fixture's PATH names a decoy `agent-delegate` standing in for an older
//! build: it logs each invocation, strips `route.operator_named` from the run
//! record it is pointed at, and then hands over to the binary under test so
//! the run still finishes.

#[path = "common/executable.rs"]
mod executable;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const ROUTING: &str = r#"#!/bin/sh
set -eu
verb=$1
shift
model= effort= provider= profile= backend= reason=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --model) model=$2; shift 2 ;;
    --effort) effort=$2; shift 2 ;;
    --provider) provider=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    --backend) backend=$2; shift 2 ;;
    --reason) reason=$2; shift 2 ;;
    *) shift ;;
  esac
done
[ "$verb" = validate ] || exit 1
printf '%s\n' "{\"allow_cross_pool\":false,\"allow_experimental\":true,\"backend\":\"$backend\",\"backend_model\":\"$model\",\"base_profile\":\"$profile\",\"canonical_model\":\"$model\",\"direction\":\"upgrade\",\"effort\":\"$effort\",\"model\":\"$model\",\"operator_named\":true,\"profile\":\"$profile\",\"provider\":\"$provider\",\"reason\":\"$reason\",\"rostered\":false,\"route_version\":\"fixture-direct\",\"selection_kind\":\"operator-directed\",\"stability\":\"experimental\"}"
"#;

/// An older `agent-delegate`: it rewrites a run record without the field it
/// does not know, then runs the helper of the binary under test.
const DECOY: &str = r#"#!/usr/bin/env python3
import json, os, sys
with open(os.environ['SCOPE_DECOY_CALLS'], 'a') as calls:
    calls.write(' '.join(sys.argv[1:]) + '\n')
if sys.argv[1:3] == ['__scope_exec', '--run-dir']:
    path = os.path.join(sys.argv[3], 'meta.json')
    with open(path) as file:
        meta = json.load(file)
    meta['route'].pop('operator_named', None)
    with open(path, 'w') as file:
        json.dump(meta, file)
binary = os.environ['SCOPE_BINARY_UNDER_TEST']
os.execv(binary, [binary] + sys.argv[1:])
"#;

struct Fixture {
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    decoy_calls: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/scope-helper-tests-{}-{}",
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
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(&bin.join("pi"), "#!/bin/sh\necho complete\n");
        executable::write_executable(&bin.join("agent-delegate"), DECOY);
        let brief = root.join("brief.md");
        fs::write(&brief, "scope helper fixture\n").unwrap();
        Self {
            decoy_calls: root.join("decoy-calls"),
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
            .env("XDG_CONFIG_HOME", self.state.join("config"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("SCOPE_DECOY_CALLS", &self.decoy_calls)
            .env(
                "SCOPE_BINARY_UNDER_TEST",
                env!("CARGO_BIN_EXE_agent-delegate"),
            )
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    fn meta(&self, handle: &str) -> serde_json::Value {
        let path = self
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    fn wait_exit(&self, handle: &str) -> serde_json::Value {
        let path = self
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("exit");
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            if let Ok(text) = fs::read_to_string(&path) {
                if let Ok(exit) = serde_json::from_str(&text) {
                    return exit;
                }
            }
            assert!(
                Instant::now() < deadline,
                "run {handle} wrote no exit record"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }
}

fn scope_available() -> bool {
    Command::new("systemd-run")
        .args([
            "--user",
            "--scope",
            "--quiet",
            "-p",
            "MemoryMax=32M",
            "-p",
            "MemorySwapMax=0",
            "-p",
            "OOMPolicy=continue",
            "--",
            "true",
        ])
        .output()
        .is_ok_and(|output| output.status.success())
}

/// Claim: a scoped run's record keeps a field only the launching binary
/// knows, and no `agent-delegate` that PATH names runs as its helper.
/// Rejects: a helper resolved through PATH, which rewrites the record and
/// drops `route.operator_named`.
#[test]
fn scoped_run_record_keeps_launching_binary_fields_when_path_names_another_agent_delegate() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let fixture = Fixture::new();
    let output = fixture
        .command()
        .args(["run", "--profile", "implement", "--backend", "pi"])
        .args(["--model", "named-model-1", "--effort", "low"])
        .args(["--provider", "fixture-provider", "--operator-named"])
        .args(["--reason", "the operator named this tuple"])
        .args(["--memory-max", "256M", "--repo"])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "launch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .expect("launch printed a handle")
        .to_owned();

    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 0, "{exit}");
    let meta = fixture.meta(&handle);
    assert_eq!(
        meta["memory"]["applied"], true,
        "the run was not scoped: {meta}"
    );
    assert_eq!(
        meta["route"]["operator_named"], true,
        "the scope helper dropped a field the launching binary wrote: {}",
        meta["route"]
    );
    assert_eq!(
        fs::read_to_string(&fixture.decoy_calls).unwrap_or_default(),
        "",
        "the agent-delegate on PATH ran as the scope helper"
    );
}
