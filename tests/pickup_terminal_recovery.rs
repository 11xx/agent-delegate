//! A recovered pickup classifies retained outcomes before admitting work.

#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::json;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static NEXT: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/pickup-terminal-recovery-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        for dir in [
            "bundle/lanes",
            "bundle/pickup/facts",
            "state/agent-delegate/runs/prior-scout",
            "bin",
        ] {
            fs::create_dir_all(root.join(dir)).unwrap();
        }
        fs::write(
            root.join("bundle/workset.json"),
            r#"{"schema":"tapes-workset/1","root":"synthetic-session","sources":[{"key":"s0","lanes":[{"id":"s0-0","first_turn":0,"last_turn":9,"file":"lanes/s0-0.md"}]}]}"#,
        )
        .unwrap();
        fs::write(root.join("bundle/lanes/s0-0.md"), "synthetic recording\n").unwrap();
        fs::write(
            root.join("bundle/pickup/facts/s0-0.jsonl"),
            r#"{"schema":"pickup-coverage/1","lane":"s0-0","assigned":{"first":"s0#0","last":"s0#9"},"read":{"first":"s0#0","last":"s0#9"},"omissions":[],"failures":[],"truncated":false,"unresolved":[],"facts":0}"#,
        )
        .unwrap();
        fs::write(
            root.join("bundle/pickup/run-state.json"),
            r#"{"schema":"pickup-run-state/1","lanes":{"s0-0":{"attempts":1,"handles":["prior-scout"],"failures":[]}}}"#,
        )
        .unwrap();
        fs::write(
            root.join("state/agent-delegate/runs/prior-scout/exit"),
            r#"{"status":1,"end_timestamp":"2026-10-26T00:00:00Z","reason":"terminal backend error: usage-limit: synthetic refusal"}"#,
        )
        .unwrap();
        let tapes = root.join("bin/tapes");
        fs::write(
            &tapes,
            "#!/bin/sh\nprintf '%s\\n' '{\"schema\":\"tapes-locate/1\",\"root\":\"synthetic-session\",\"stale\":false,\"sources\":[],\"references\":[]}'\n",
        )
        .unwrap();
        fs::set_permissions(tapes, fs::Permissions::from_mode(0o755)).unwrap();
        Fixture { root }
    }

    fn pickup(&self) -> Output {
        self.command(false)
    }

    fn interrupted_dispatch(&self, matching_runs: usize) -> String {
        let label = "pickup-s0-0-synthetic-intent";
        let bundle = self.root.join("bundle");
        let history = json!({
            "schema": "pickup-run-state/1",
            "lanes": {"s0-0": {
                "attempts": 1,
                "handles": [],
                "failures": [],
                "launching": {"label": label, "backend": "pi"}
            }}
        });
        fs::write(bundle.join("pickup/run-state.json"), history.to_string()).unwrap();
        let mut latest = String::new();
        for index in 0..matching_runs {
            latest = format!("{label}-20261026T000000Z-{index:04x}");
            let run = self.root.join("state/agent-delegate/runs").join(&latest);
            fs::create_dir_all(&run).unwrap();
            let meta = json!({
                "route": {"backend": "pi", "effort": "low", "model": "fixture-scout",
                    "profile": "explore", "provider": "fixture-provider",
                    "route_version": "fixture", "stability": "stable"},
                "backend": "pi", "mode": "run", "program": "pi", "argv": [],
                "cwd": bundle, "repo": bundle,
                "brief_path": bundle.join("pickup/briefs/s0-0.md"),
                "label": label, "start_timestamp": "2026-10-26T00:00:00Z",
                "first_output_deadline": "2026-10-26T00:01:30Z"
            });
            fs::write(run.join("meta.json"), meta.to_string()).unwrap();
            fs::copy(
                self.root.join("state/agent-delegate/runs/prior-scout/exit"),
                run.join("exit"),
            )
            .unwrap();
        }
        latest
    }

    fn command(&self, dry_run: bool) -> Output {
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .args(["pickup", "synthetic-session", "--bundle"])
            .arg(self.root.join("bundle"));
        if dry_run {
            command.arg("--dry-run");
        } else {
            command.args(["--backend", "pi", "--lanes", "1"]);
        }
        command
            .env("XDG_STATE_HOME", self.root.join("state"))
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("AGENT_DELEGATE_TAPES", self.root.join("bin/tapes"))
            .output()
            .unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Coverage written before a quota refusal must not hide that outcome when
/// pickup restarts after the scout has already ended.
#[test]
fn terminal_quota_refusal_is_collected_before_covered_output_is_reused() {
    let fixture = Fixture::new();
    let output = fixture.pickup();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let coverage = fs::read_to_string(fixture.root.join("bundle/pickup/coverage.json")).unwrap();
    assert!(coverage.contains("usage-limit refusal"), "{coverage}");
    assert!(coverage.contains("\"complete\": false"), "{coverage}");
    let history = fs::read_to_string(fixture.root.join("bundle/pickup/run-state.json")).unwrap();
    assert!(
        history.contains("\"collected\": \"prior-scout\""),
        "{history}"
    );
}

/// A run whose exit cannot be read remains uncertain; it must not be
/// silently treated as a completed covered lane.
#[test]
fn unreadable_retained_exit_refuses_recovery() {
    let fixture = Fixture::new();
    fs::write(
        fixture
            .root
            .join("state/agent-delegate/runs/prior-scout/exit"),
        "{",
    )
    .unwrap();
    let output = fixture.pickup();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("read retained pickup run prior-scout"),
        "{output:?}"
    );
    assert!(!fixture.root.join("bundle/pickup/coverage.json").exists());
}

/// A missing retained run is uncertainty, not proof of completed coverage.
#[test]
fn a_missing_retained_run_refuses_recovery() {
    let fixture = Fixture::new();
    fs::remove_dir_all(fixture.root.join("state/agent-delegate/runs/prior-scout")).unwrap();
    let output = fixture.pickup();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("retained pickup run prior-scout is missing"),
        "{output:?}"
    );
    assert!(!fixture.root.join("bundle/pickup/coverage.json").exists());
}

/// A corrupt durable history cannot permit another unaccounted scout.
#[test]
fn malformed_run_state_refuses_recovery() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("bundle/pickup/run-state.json"), "{").unwrap();
    let output = fixture.pickup();
    assert!(!output.status.success(), "{output:?}");
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        error.contains("parse") && error.contains("run-state.json"),
        "{output:?}"
    );
    assert!(!fixture.root.join("bundle/pickup/coverage.json").exists());
}

/// An unreadable verified-facts file cannot be advertised as empty or erase
/// the reread references already written.
#[test]
fn unreadable_verified_facts_preserve_previous_reread_files() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.root.join("bundle/pickup/facts.verified.jsonl")).unwrap();
    let reread = fixture.root.join("bundle/pickup/reread/claim.jsonl");
    fs::create_dir_all(reread.parent().unwrap()).unwrap();
    fs::write(&reread, "retained reread evidence\n").unwrap();
    let output = fixture.command(true);
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("is not a regular file"),
        "{output:?}"
    );
    assert_eq!(
        fs::read_to_string(reread).unwrap(),
        "retained reread evidence\n"
    );
}

/// A crash after dispatch but before saving its returned handle must recover
/// that exact run and classify its quota refusal.
#[test]
fn a_launch_intent_recovers_its_unique_retained_run() {
    let fixture = Fixture::new();
    let handle = fixture.interrupted_dispatch(1);
    let output = fixture.pickup();
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let state = fs::read_to_string(fixture.root.join("bundle/pickup/run-state.json")).unwrap();
    assert!(state.contains(&handle), "{state}");
    assert!(!state.contains("launching"), "{state}");
    let coverage = fs::read_to_string(fixture.root.join("bundle/pickup/coverage.json")).unwrap();
    assert!(coverage.contains("usage-limit refusal"), "{coverage}");
}

/// An intent with no receipt proves neither that dispatch happened nor that
/// it did not; another launch must remain held.
#[test]
fn a_launch_intent_without_a_receipt_refuses_a_duplicate() {
    let fixture = Fixture::new();
    fixture.interrupted_dispatch(0);
    let output = fixture.pickup();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("has no matching retained run"),
        "{output:?}"
    );
    assert!(!fixture.root.join("bundle/pickup/coverage.json").exists());
}

/// Matching labels do not authorize choosing between conflicting receipts.
#[test]
fn an_ambiguous_launch_intent_refuses_a_duplicate() {
    let fixture = Fixture::new();
    fixture.interrupted_dispatch(2);
    let output = fixture.pickup();
    assert!(!output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("matches 2 retained runs"),
        "{output:?}"
    );
    assert!(!fixture.root.join("bundle/pickup/coverage.json").exists());
}
