//! `agent-delegate pickup --dry-run` against a stub tapes that freezes a
//! synthetic workset.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use executable::write_executable;
use serde_json::Value;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static COUNTER: AtomicUsize = AtomicUsize::new(0);

struct Fixture {
    root: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("target")
            .join(format!(
                "pickup-fixture-{}-{}",
                std::process::id(),
                COUNTER.fetch_add(1, Ordering::Relaxed)
            ));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(root.join("bin")).unwrap();
        write_executable(&root.join("tapes"), STUB_TAPES);
        // Any backend or resolver the verb started would leave a trace here.
        for program in ["claude", "codex", "pi", "opencode", "agent-routing"] {
            write_executable(
                &root.join("bin").join(program),
                format!("#!/bin/sh\necho {program} >> \"$(dirname \"$0\")/../launched\"\n"),
            );
        }
        Fixture { root }
    }

    fn bundle(&self) -> PathBuf {
        self.root.join("bundle")
    }

    fn pickup(&self, extra: &[&str]) -> Output {
        let path = format!(
            "{}:{}",
            self.root.join("bin").display(),
            std::env::var("PATH").unwrap_or_default()
        );
        Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .arg("pickup")
            .arg("sess-1")
            .arg("--bundle")
            .arg(self.bundle())
            .args(extra)
            .env("AGENT_DELEGATE_TAPES", self.root.join("tapes"))
            .env("PATH", path)
            .env("XDG_STATE_HOME", self.root.join("state"))
            .output()
            .unwrap()
    }

    fn tapes_calls(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("tapes-calls"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn assert_nothing_launched(&self) {
        assert!(
            !self.root.join("launched").exists(),
            "a backend was launched"
        );
        assert!(
            !self.root.join("state/agent-delegate").exists(),
            "a run was recorded"
        );
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Records its arguments and writes a two-source workset with three lanes.
const STUB_TAPES: &str = r##"#!/bin/sh
echo "$*" >> "$(dirname "$0")/tapes-calls"
[ "$1" = workset ] || exit 2
shift
bundle=
while [ $# -gt 0 ]; do
  case "$1" in
    --bundle) bundle=$2; shift ;;
  esac
  shift
done
if [ -n "$STUB_TAPES_FAIL" ]; then echo "session not found: sess-1" >&2; exit 1; fi
mkdir -p "$bundle/lanes"
cat > "$bundle/workset.json" <<'JSON'
{"schema":"tapes-workset/1","root":"sess-1","lane_bytes":65536,"sources":[
 {"key":"s0","role":"root","lanes":[
  {"id":"s0-0","first_turn":0,"last_turn":9,"file":"lanes/s0-0.md"},
  {"id":"s0-1","first_turn":10,"last_turn":19,"file":"lanes/s0-1.md"}]},
 {"key":"s1","role":"child","lanes":[
  {"id":"s1-0","first_turn":0,"last_turn":4,"file":"lanes/s1-0.md"}]}]}
JSON
for lane in s0-0 s0-1 s1-0; do echo "# Lane $lane" > "$bundle/lanes/$lane.md"; done
"##;

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

fn plan(bundle: &Path) -> Value {
    serde_json::from_slice(&fs::read(bundle.join("pickup/plan.json")).unwrap()).unwrap()
}

#[test]
fn dry_run_freezes_the_workset_and_writes_briefs_and_plan() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--dry-run", "--lane-bytes", "16KiB"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(
        fixture.tapes_calls(),
        [format!(
            "workset sess-1 --bundle {} --lane-bytes 16KiB",
            fixture.bundle().display()
        )]
    );

    let bundle = fixture.bundle().canonicalize().unwrap();
    let plan = plan(&bundle);
    assert_eq!(plan["schema"], "pickup-plan/1");
    assert_eq!(plan["workset"]["schema"], "tapes-workset/1");
    assert_eq!(plan["workset"]["root"], "sess-1");
    let lanes = plan["lanes"].as_array().unwrap();
    let ids: Vec<_> = lanes
        .iter()
        .map(|lane| lane["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["s0-0", "s0-1", "s1-0"]);

    let lane = &lanes[1];
    assert_eq!(lane["source"], "s0");
    assert_eq!(lane["route_profile"], "explore");
    assert_eq!(lane["assigned"]["first"], "s0#10");
    assert_eq!(lane["assigned"]["last"], "s0#19");
    let lane_file = bundle.join("lanes/s0-1.md");
    let brief_path = bundle.join("pickup/briefs/s0-1.md");
    let output_path = bundle.join("pickup/facts/s0-1.jsonl");
    assert_eq!(lane["lane_file"], lane_file.to_str().unwrap());
    assert_eq!(lane["brief"], brief_path.to_str().unwrap());
    assert_eq!(lane["output"], output_path.to_str().unwrap());
    assert!(!output_path.exists(), "a dry run writes no lane output");

    let brief = fs::read_to_string(&brief_path).unwrap();
    for required in [
        format!("Read only this file: `{}`", lane_file.display()),
        format!("Write only this file: `{}`", output_path.display()),
        "\"schema\":\"pickup-fact/1\"".to_owned(),
        "\"schema\":\"pickup-coverage/1\"".to_owned(),
        "`side-effect`".to_owned(),
        "`question`".to_owned(),
        "Never cite the margin".to_owned(),
        "from `s0#10` to `s0#19`".to_owned(),
        "Do not run git, network, journal or\nArc commands".to_owned(),
        "Do not start other agents".to_owned(),
        "reply with one line".to_owned(),
    ] {
        assert!(brief.contains(&required), "brief is missing {required:?}");
    }
    fixture.assert_nothing_launched();
}

#[test]
fn an_existing_workset_is_reused_without_calling_tapes() {
    let fixture = Fixture::new();
    assert!(fixture.pickup(&["--dry-run"]).status.success());
    assert_eq!(fixture.tapes_calls().len(), 1);
    let output = fixture.pickup(&["--dry-run"]);
    assert!(output.status.success(), "{}", stderr(&output));
    assert_eq!(fixture.tapes_calls().len(), 1, "tapes was called again");
    assert_eq!(
        plan(&fixture.bundle())["lanes"].as_array().unwrap().len(),
        3
    );
    fixture.assert_nothing_launched();
}

#[test]
fn a_workset_with_another_schema_is_refused() {
    let fixture = Fixture::new();
    fs::create_dir_all(fixture.bundle()).unwrap();
    fs::write(
        fixture.bundle().join("workset.json"),
        r#"{"schema":"tapes-workset/2","root":"sess-1","sources":[]}"#,
    )
    .unwrap();
    let output = fixture.pickup(&["--dry-run"]);
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("\"tapes-workset/2\""),
        "{}",
        stderr(&output)
    );
    assert!(fixture.tapes_calls().is_empty());
    assert!(!fixture.bundle().join("pickup/plan.json").exists());
}

#[test]
fn without_dry_run_a_backend_is_required() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&[]);
    assert!(!output.status.success());
    assert!(stderr(&output).contains("--backend"), "{}", stderr(&output));
    assert!(fixture.tapes_calls().is_empty());
    fixture.assert_nothing_launched();
}

#[test]
fn lanes_below_one_are_refused() {
    let fixture = Fixture::new();
    let output = fixture.pickup(&["--backend", "pi", "--lanes", "0"]);
    assert!(!output.status.success());
    assert!(stderr(&output).contains("--lanes must be at least 1"));
    assert!(fixture.tapes_calls().is_empty());
    fixture.assert_nothing_launched();
}

#[test]
fn a_failed_tapes_workset_carries_its_stderr() {
    let fixture = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["pickup", "sess-1", "--dry-run", "--bundle"])
        .arg(fixture.bundle())
        .env("AGENT_DELEGATE_TAPES", fixture.root.join("tapes"))
        .env("STUB_TAPES_FAIL", "1")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("session not found: sess-1"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn a_missing_tapes_executable_is_named() {
    let fixture = Fixture::new();
    let output = Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
        .args(["pickup", "sess-1", "--dry-run", "--bundle"])
        .arg(fixture.bundle())
        .env("AGENT_DELEGATE_TAPES", fixture.root.join("no-tapes"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(
        stderr(&output).contains("AGENT_DELEGATE_TAPES"),
        "{}",
        stderr(&output)
    );
}
