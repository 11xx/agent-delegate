//! The memory scope's helper is the binary that launched the run, and it
//! outlives the backend it supervises. The helper rewrites `meta.json`, so a
//! different `agent-delegate` on PATH, such as an older installed one, must
//! never run as the helper and drop fields it does not know from the record.
//! The helper also records the scope's OOM kills, so the kernel must reach
//! every backend process before it.
//!
//! The fixture's PATH names a decoy `agent-delegate` standing in for an older
//! build: it logs each invocation, strips `route.operator_named` from the run
//! record it is pointed at, and then hands over to the binary under test so
//! the run still finishes.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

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

/// `complete` exits at once. `memfd` fills an unmapped memfd until the kernel
/// kills it: the memory is charged to the scope but appears in no process's
/// resident set, so the backend stays smaller than the helper beside it.
const PI: &str = r#"#!/usr/bin/env python3
import os
if os.environ.get('SCOPE_FIXTURE_MODE') == 'memfd':
    fill = os.memfd_create('scope-fixture')
    chunk = b'x' * (1 << 20)
    while True:
        os.write(fill, chunk)
print('complete', flush=True)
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
        executable::write_executable(&bin.join("pi"), PI);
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

    /// Launch a scoped directed run of the fixture backend in `mode`, with
    /// the launcher at `oom_score_adj` when one is given.
    fn launch(&self, mode: &str, memory_max: &str, oom_score_adj: Option<&'static str>) -> String {
        let mut command = self.command();
        if let Some(score) = oom_score_adj {
            use std::os::unix::process::CommandExt;
            unsafe {
                command.pre_exec(move || fs::write("/proc/self/oom_score_adj", score));
            }
        }
        let output = command
            .env("SCOPE_FIXTURE_MODE", mode)
            .args(["run", "--profile", "implement", "--backend", "pi"])
            .args(["--model", "named-model-1", "--effort", "low"])
            .args(["--provider", "fixture-provider", "--operator-named"])
            .args(["--reason", "the operator named this tuple"])
            .args(["--memory-max", memory_max, "--repo"])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .expect("launch printed a handle")
            .to_owned()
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
    let handle = fixture.launch("complete", "256M", None);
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

/// Claim: when a backend smaller than the helper exhausts its scope, the
/// kernel kills the backend, and the run ends with the memory-limit reason
/// and its OOM count. This holds for a run launched from inside another run's
/// backend, whose processes all inherit that backend's oom_score_adj of 1000.
/// Rejects: a helper the kernel ranks beside the backend, including one that
/// keeps the inherited 1000, which dies first as the larger process and
/// leaves a 137 exit with no memory evidence.
#[test]
fn scope_oom_kills_the_backend_before_the_helper_that_records_it() {
    if !scope_available() {
        eprintln!("skipping scope test: systemd-run --user with MemoryMax is unavailable");
        return;
    }
    let fixture = Fixture::new();
    let handle = fixture.launch("memfd", "64M", Some("1000"));
    let exit = fixture.wait_exit(&handle);
    assert_eq!(exit["status"], 137, "{exit}");
    let reason = exit["reason"].as_str().unwrap_or_default();
    assert!(
        reason.contains("memory-limit") && reason.contains("oom_kill="),
        "the scope's OOM kill left no memory evidence: {exit}"
    );
    let meta = fixture.meta(&handle);
    assert_eq!(meta["memory"]["applied"], true, "{meta}");
    let run_dir = fixture.state.join("agent-delegate/runs").join(&handle);
    assert!(
        run_dir.join("scope-status").is_file(),
        "the scope helper died before recording the backend's status"
    );
}
