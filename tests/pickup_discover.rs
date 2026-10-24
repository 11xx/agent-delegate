//! `agent-delegate pickup` resolving a session from tapes selectors, choosing
//! its default bundle, and naming the lead's next step.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use executable::write_executable;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

/// Logs every call to `calls`. `show` resolves any selection to codex
/// session `01ab-resolved` unless `refuse` exists; `workset` freezes a
/// one-lane workset.
const STUB_TAPES: &str = r##"#!/usr/bin/env python3
import json, os, sys
root = os.path.dirname(os.path.abspath(__file__))
args = sys.argv[1:]
open(os.path.join(root, "calls"), "a").write(" ".join(args) + "\n")
if args[0] == "show":
    if os.path.exists(os.path.join(root, "refuse")):
        print("error: no session matches the scope", file=sys.stderr)
        sys.exit(1)
    print("Note: self is codex session 01ab-caller", file=sys.stderr)
    print(json.dumps({"schema": "tapes-session/19", "session": {"id": "01ab-resolved",
        "source": {"origin": "codex", "recorded_harness": "codex"}}, "messages": []}))
elif args[0] == "workset":
    bundle = args[args.index("--bundle") + 1]
    os.makedirs(os.path.join(bundle, "lanes"))
    open(os.path.join(bundle, "lanes", "s0-0.md"), "w").write("# Lane s0-0\n")
    json.dump({"schema": "tapes-workset/1", "root": args[1], "sources": [{"key": "s0",
        "lanes": [{"id": "s0-0", "first_turn": 0, "last_turn": 3, "file": "lanes/s0-0.md"}]}]},
        open(os.path.join(bundle, "workset.json"), "w"))
else:
    sys.exit(2)
"##;

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "pickup-discover-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("cache")).unwrap();
        write_executable(&root.join("tapes"), STUB_TAPES);
        Fixture { root }
    }

    fn pickup(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .arg("pickup")
            .args(args)
            .env("AGENT_DELEGATE_TAPES", self.root.join("tapes"))
            .env("XDG_CACHE_HOME", self.root.join("cache"))
            .env("XDG_STATE_HOME", self.root.join("state"))
            // The fixture sits inside this crate's checkout; repository
            // discovery must stop at the fixture root.
            .env("GIT_CEILING_DIRECTORIES", &self.root)
            .output()
            .unwrap()
    }

    fn calls(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("calls"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn default_bundle(&self) -> PathBuf {
        self.root
            .join("cache/agent-delegate/pickup/codex-01ab-resolved")
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn report(output: &Output) -> String {
    format!(
        "status {}\nstdout {}\nstderr {}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn selectors_pass_through_and_the_resolved_session_is_frozen() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&[
        "--latest",
        "--here",
        "--harness",
        "codex",
        "--exclude",
        "self",
        "--exclude",
        "01ab-old",
        "--dry-run",
    ]);
    assert!(output.status.success(), "{}", report(&output));
    let calls = fixture.calls();
    assert_eq!(calls.len(), 2, "{calls:?}");
    let show: Vec<&str> = calls[0].split(' ').collect();
    assert_eq!(show[0], "show");
    for selector in ["--latest", "--here", "--tail", "--json"] {
        assert!(show.contains(&selector), "{calls:?}");
    }
    assert!(calls[0].contains("--harness codex"), "{calls:?}");
    assert!(
        calls[0].contains("--exclude self --exclude 01ab-old"),
        "{calls:?}"
    );
    assert!(calls[1].starts_with("workset 01ab-resolved "), "{calls:?}");
    assert!(calls[1].contains("--harness codex"), "{calls:?}");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("pickup: codex session 01ab-resolved (latest in this project)"),
        "{stderr}"
    );
    assert!(
        stderr.contains("Note: self is codex session 01ab-caller"),
        "{stderr}"
    );

    let project = fixture.root.join("project");
    let output = fixture.pickup(&[
        "self",
        "--project",
        project.to_str().unwrap(),
        "--global",
        "--dry-run",
    ]);
    assert!(output.status.success(), "{}", report(&output));
    let calls = fixture.calls();
    assert!(calls[2].starts_with("show self "), "{calls:?}");
    assert!(
        calls[2].contains(&format!("--project {}", project.display())),
        "{calls:?}"
    );
    assert!(calls[2].contains("--global"), "{calls:?}");
}

#[test]
fn a_refused_resolution_carries_tapes_stderr() {
    let fixture = Fixture::new();
    fs::write(fixture.root.join("refuse"), "").unwrap();
    let output = fixture.pickup(&["--latest", "--here", "--dry-run"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("no session matches the scope"),
        "{}",
        report(&output)
    );
    assert_eq!(fixture.calls().len(), 1, "nothing ran after the refusal");
}

#[test]
fn the_default_bundle_is_per_session_and_reused() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--latest", "--dry-run"]);
    assert!(output.status.success(), "{}", report(&output));
    let bundle = fixture.default_bundle();
    assert!(bundle.join("workset.json").exists(), "{}", report(&output));
    assert!(bundle.join("pickup/plan.json").exists());
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains(&format!("pickup: bundle {}", bundle.display())),
        "{}",
        report(&output)
    );

    let output = fixture.pickup(&["--latest", "--dry-run"]);
    assert!(output.status.success(), "{}", report(&output));
    let worksets = fixture
        .calls()
        .iter()
        .filter(|call| call.starts_with("workset"))
        .count();
    assert_eq!(
        worksets,
        1,
        "the rerun reused the bundle: {:?}",
        fixture.calls()
    );

    let explicit = fixture.root.join("explicit");
    let output = fixture.pickup(&[
        "--latest",
        "--dry-run",
        "--bundle",
        explicit.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", report(&output));
    assert!(explicit.join("workset.json").exists());
}

#[test]
fn a_default_bundle_inside_a_repository_is_refused() {
    let fixture = Fixture::new();
    let cache = fixture.root.join("cache");
    assert!(Command::new("git")
        .args(["init", "-q"])
        .arg(&cache)
        .env("GIT_CONFIG_GLOBAL", fixture.root.join(".gitconfig"))
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .status()
        .unwrap()
        .success());
    let output = fixture.pickup(&["--latest", "--dry-run"]);
    assert!(!output.status.success());
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(stderr.contains("inside a Git repository"), "{stderr}");
    assert!(stderr.contains("--bundle"), "{stderr}");
    assert!(!fixture.default_bundle().exists());
}

#[test]
fn a_session_together_with_latest_is_refused() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["01ab-named", "--latest", "--dry-run"]);
    assert!(!output.status.success());
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cannot be used with '--latest'"),
        "{}",
        report(&output)
    );
    assert!(fixture.calls().is_empty());
}

#[test]
fn the_next_block_names_the_files_and_the_reread_command() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--latest", "--dry-run"]);
    assert!(output.status.success(), "{}", report(&output));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let bundle = fixture.default_bundle();
    let pickup = bundle.join("pickup");
    for required in [
        "next:".to_owned(),
        pickup.join("facts.verified.jsonl").display().to_string(),
        "operator-direction, side-effect, debt and question".to_owned(),
        pickup.join("reread").display().to_string(),
        "arc catchup".to_owned(),
    ] {
        assert!(
            stdout.contains(&required),
            "next block is missing {required:?}:\n{stdout}"
        );
    }
    assert!(!stdout.contains("reconcile.verified.jsonl"), "{stdout}");
}

#[test]
fn a_bundle_frozen_for_another_session_is_refused_before_any_work() {
    let fixture = Fixture::new();
    let bundle = fixture.root.join("reused");
    fs::create_dir_all(&bundle).unwrap();
    fs::write(
        bundle.join("workset.json"),
        r#"{"schema":"tapes-workset/1","root":"01ab-other","sources":[{"key":"s0","harness":"codex","session_id":"01ab-other","lanes":[]}]}"#,
    )
    .unwrap();
    for args in [
        vec!["--latest", "--harness", "codex", "--global", "--dry-run"],
        vec!["01ab", "--dry-run"],
    ] {
        let mut full = args.clone();
        full.extend(["--bundle", bundle.to_str().unwrap()]);
        let output = fixture.pickup(&full);
        assert!(!output.status.success(), "{args:?}: {}", report(&output));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("01ab-other") && stderr.contains("01ab-resolved"),
            "{args:?}: {stderr}"
        );
        assert!(!bundle.join("pickup").exists(), "{args:?}: work began");
    }

    // The same session, named exactly, reuses the bundle.
    fs::write(
        bundle.join("workset.json"),
        r#"{"schema":"tapes-workset/1","root":"01ab-resolved","sources":[{"key":"s0","harness":"codex","session_id":"01ab-resolved","lanes":[]}]}"#,
    )
    .unwrap();
    let output = fixture.pickup(&[
        "--latest",
        "--dry-run",
        "--bundle",
        bundle.to_str().unwrap(),
    ]);
    assert!(output.status.success(), "{}", report(&output));

    // A different harness under the same id is a different session.
    fs::write(
        bundle.join("workset.json"),
        r#"{"schema":"tapes-workset/1","root":"01ab-resolved","sources":[{"key":"s0","harness":"claude","session_id":"01ab-resolved","lanes":[]}]}"#,
    )
    .unwrap();
    let output = fixture.pickup(&[
        "--latest",
        "--dry-run",
        "--bundle",
        bundle.to_str().unwrap(),
    ]);
    assert!(!output.status.success(), "{}", report(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("claude"),
        "{}",
        report(&output)
    );
}
