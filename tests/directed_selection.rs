//! Directed-selection launches: an explicit model tuple keeps the ordinary
//! run record, keeps its tuple across follow-ups, and is still refused by
//! routing policy before anything launches.
//!
//! The fixture answers `agent-routing validate` for a fixed tuple matrix, and
//! its fake `codex` records its argv and native assistant message. Invented
//! models keep routing policy independent of a changing provider roster.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const CODEX_SESSION: &str = "7f1e2d3c-4b5a-6978-8c9d-0e1f2a3b4c5d";

/// A launch fixture with a fake routing CLI and a fake Codex backend.
struct DirectedFixture {
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
    follow_up_brief: PathBuf,
    routing_calls: PathBuf,
    backend_calls: PathBuf,
    policy_change: PathBuf,
}

impl DirectedFixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/directed-selection-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&task).unwrap();

        let routing_calls = root.join("routing-calls");
        let backend_calls = root.join("backend-calls");
        let policy_change = root.join("policy-change");
        executable::write_executable(
            &bin.join("agent-routing"),
            r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$ROUTING_CALLS"
verb=$1
shift
model=
effort=
provider=
profile=
backend=
reason=
experimental=0
while [ "$#" -gt 0 ]; do
  case "$1" in
    --model) model=$2; shift 2 ;;
    --effort) effort=$2; shift 2 ;;
    --provider) provider=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    --backend) backend=$2; shift 2 ;;
    --reason) reason=$2; shift 2 ;;
    --allow-experimental) experimental=1; shift ;;
    --json) shift ;;
    *) shift ;;
  esac
done
refuse() {
  printf 'agent-routing: cannot validate operator-directed selection\n' >&2
  printf '{"schema":"agent-routing-refusal/1","kind":"%s","message":"%s"}\n' "$1" "$2" >&2
  exit 1
}
if [ "$verb" = resolve ]; then
  printf '%s\n' '{"backend":"codex","effort":"low","model":"resolved-model-1","profile":"implement","provider":"fixture-provider","route_version":"fixture-resolved","stability":"stable"}'
  exit 0
fi
[ "$verb" = validate ] || refuse unknown-verb "unknown routing verb $verb"
# A tier the profile's escalation sources seat above its baseline: stable
# without the experimental opt-in until the policy change unseats it.
if [ "$model" = escalation-model-1 ]; then
  [ ! -f "$ROUTING_POLICY_CHANGE" ] || refuse stability "operator-directed selection of 'escalation-model-1' at '$effort' is not a seated escalation of '$profile' on '$backend'; pass --allow-experimental to opt in"
  [ "$effort" = xhigh ] || refuse unknown-effort "unknown effort for escalation-model-1: $effort"
  printf '%s\n' "{\"backend\":\"$backend\",\"backend_model\":\"escalation-model-1\",\"base_profile\":\"$profile\",\"baseline\":\"directed-model-1#high\",\"canonical_model\":\"escalation-model-1\",\"direction\":\"upgrade\",\"effort\":\"$effort\",\"model\":\"escalation-model-1\",\"profile\":\"$profile\",\"provider\":\"$provider\",\"reason\":\"$reason\",\"rostered\":false,\"route_version\":\"fixture-direct\",\"selection_kind\":\"operator-escalation\",\"stability\":\"stable\"}"
  exit 0
fi
[ ! -f "$ROUTING_POLICY_CHANGE" ] || refuse prohibited "prohibited: directed-model-1 at $effort"
case "$model" in
  directed-model-1) ;;
  *) refuse unknown-model "unknown model '$model'; models.toml has no model fact for it" ;;
esac
case "$effort" in
  high) ;;
  max) refuse prohibited "prohibited: directed-model-1 at max" ;;
  *) refuse unknown-effort "unknown effort for directed-model-1: $effort" ;;
esac
[ "$experimental" = 1 ] || refuse stability "operator-directed selection of 'directed-model-1' is unrostered/experimental; pass --allow-experimental to opt in"
printf '%s\n' "{\"backend\":\"$backend\",\"backend_model\":\"directed-model-1\",\"base_profile\":\"$profile\",\"canonical_model\":\"directed-model-1\",\"effort\":\"$effort\",\"model\":\"directed-model-1\",\"profile\":\"$profile\",\"provider\":\"$provider\",\"reason\":\"$reason\",\"rostered\":false,\"route_version\":\"fixture-direct\",\"selection_kind\":\"operator-directed\",\"stability\":\"experimental\"}"
"#,
        );
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        let session_header =
            serde_json::json!({"type":"session_meta","payload":{"id":CODEX_SESSION,"cwd":task}});
        let native_result = serde_json::json!({"type":"response_item","payload":{"type":"message","role":"assistant","content":[{"type":"output_text","text":"directed fixture verdict"}]}});
        executable::write_executable(
            &bin.join("codex"),
            format!(
                r#"#!/bin/sh
cat > /dev/null
printf '%s\n' "$*" >> "$CODEX_CALLS"
report=
previous=
for argument in "$@"; do
  [ "$previous" != -o ] || report=$argument
  previous=$argument
done
[ -z "$report" ] || printf 'wrong artifact result\n' > "$report"
if [ "${{CODEX_SILENT:-0}}" != 1 ]; then
  recording="$CODEX_HOME/sessions/2026/11/15/rollout-2026-11-15T00-00-00-{CODEX_SESSION}.jsonl"
  mkdir -p "${{recording%/*}}"
  printf '%s\n' '{session_header}' '{native_result}' >> "$recording"
fi
[ "${{CODEX_SILENT:-0}}" = 1 ] || printf 'session id: {CODEX_SESSION}\n'
[ "${{CODEX_SILENT:-0}}" = 1 ] || printf 'directed fixture ran\n'
exit 0
"#
            ),
        );

        let brief = root.join("brief.md");
        fs::write(&brief, "Do the directed fixture task.\n").unwrap();
        let follow_up_brief = root.join("follow-up.md");
        fs::write(&follow_up_brief, "Continue the directed fixture task.\n").unwrap();

        Self {
            bin,
            state,
            task,
            brief,
            follow_up_brief,
            routing_calls,
            backend_calls,
            policy_change,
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
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("ROUTING_CALLS", &self.routing_calls)
            .env("ROUTING_POLICY_CHANGE", &self.policy_change)
            .env("CODEX_CALLS", &self.backend_calls)
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    /// A complete directed `run` command, with the named tuple as its only
    /// variable part.
    fn directed_command(&self, model: &str, effort: &str) -> Command {
        self.directed_command_for_profile("implement", model, effort)
    }

    fn directed_command_for_profile(&self, profile: &str, model: &str, effort: &str) -> Command {
        let mut command = self.command();
        command
            .arg("run")
            .arg("--no-steerable")
            .args([
                "--profile",
                profile,
                "--backend",
                "codex",
                "--sandbox",
                "read-only",
            ])
            .arg("--model")
            .arg(model)
            .arg("--effort")
            .arg(effort)
            .args(["--provider", "fixture-provider"])
            .args(["--reason", "operator directed probe"])
            .arg("--allow-experimental")
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief);
        command
    }

    /// A directed `run` of the fixture's seated escalation tier, without the
    /// experimental opt-in a stable escalation does not need.
    fn escalation_command(&self) -> Command {
        let mut command = self.command();
        command
            .arg("run")
            .arg("--no-steerable")
            .args([
                "--profile",
                "explore",
                "--backend",
                "codex",
                "--sandbox",
                "read-only",
            ])
            .args(["--model", "escalation-model-1", "--effort", "xhigh"])
            .args(["--provider", "fixture-provider"])
            .args(["--reason", "operator directed probe"])
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief);
        command
    }

    fn resolved_command(&self) -> Command {
        let mut command = self.command();
        command
            .arg("run")
            .arg("--no-steerable")
            .args([
                "--profile",
                "implement",
                "--backend",
                "codex",
                "--sandbox",
                "read-only",
            ])
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief);
        command
    }

    fn start_resolved_run(&self) -> String {
        let output = self.resolved_command().output().unwrap();
        assert!(
            output.status.success(),
            "resolved launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let handle = self.handle(&output);
        self.wait_for_session(&handle);
        handle
    }

    fn runs_dir(&self) -> PathBuf {
        self.state.join("agent-delegate").join("runs")
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.runs_dir().join(handle)
    }

    fn handle(&self, output: &Output) -> String {
        let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
        stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap_or_else(|| panic!("no handle in {stdout:?}"))
            .trim()
            .to_owned()
    }

    fn meta(&self, handle: &str) -> serde_json::Value {
        let path = self.run_dir(handle).join("meta.json");
        serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap()
    }

    fn routing_calls(&self) -> String {
        fs::read_to_string(&self.routing_calls).unwrap_or_default()
    }

    fn backend_calls(&self) -> String {
        fs::read_to_string(&self.backend_calls).unwrap_or_default()
    }

    /// Wait for a file to hold the marker, so an asynchronous child's output
    /// is not read before it arrives.
    fn wait_for(path: &Path, marker: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if let Ok(recorded) = fs::read_to_string(path) {
                if recorded.contains(marker) {
                    return recorded;
                }
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("{} never contained {marker:?}", path.display());
    }

    fn wait_for_session(&self, handle: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while Instant::now() < deadline {
            if self.meta(handle)["session_id"].as_str() == Some(CODEX_SESSION) {
                return;
            }
            thread::sleep(Duration::from_millis(20));
        }
        panic!("the fake backend session id never reached the run record");
    }

    fn assert_refused_before_launch(&self, output: &Output, expected: &[&str]) {
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success(), "expected a refusal: {stderr}");
        for needle in expected {
            assert!(stderr.contains(needle), "missing {needle:?} in {stderr}");
        }
        assert!(
            !self.backend_calls.exists(),
            "the backend was launched despite the refusal"
        );
        assert!(
            !self.runs_dir().exists() || fs::read_dir(self.runs_dir()).unwrap().next().is_none(),
            "a refused launch created a run record"
        );
    }

    fn assert_stored_follow_up_refused_before_launch(
        &self,
        output: &Output,
        parent_handle: &str,
        backend_calls_before: &str,
        expected: &[&str],
    ) {
        let stderr = String::from_utf8_lossy(&output.stderr).into_owned();
        assert!(!output.status.success(), "expected a refusal: {stderr}");
        for needle in expected {
            assert!(stderr.contains(needle), "missing {needle:?} in {stderr}");
        }
        assert_eq!(
            self.backend_calls(),
            backend_calls_before,
            "the backend launched despite the refusal"
        );
        assert!(self.run_dir(parent_handle).exists());
        assert_eq!(
            fs::read_dir(self.runs_dir()).unwrap().count(),
            1,
            "a refused follow-up created a run record"
        );
    }
}

/// Claim: a directed tuple keeps its ordinary run metadata and native last
/// message without a report file. Rejects an artifact result or lost routing
/// provenance when no configured profile seats the tuple.
#[test]
fn a_directed_tuple_absent_from_every_profile_keeps_the_ordinary_run_record() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .directed_command("directed-model-1", "high")
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "directed launch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = fixture.handle(&output);
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        stdout.contains("selection: operator-directed canonical_model=directed-model-1"),
        "the launch record does not name the selection: {stdout}"
    );

    let meta = fixture.meta(&handle);
    let route = &meta["route"];
    assert_eq!(route["selection_kind"], "operator-directed");
    assert_eq!(route["base_profile"], "implement");
    assert_eq!(route["profile"], "implement");
    assert_eq!(route["canonical_model"], "directed-model-1");
    assert_eq!(route["backend_model"], "directed-model-1");
    assert_eq!(route["model"], "directed-model-1");
    assert_eq!(route["effort"], "high");
    assert_eq!(route["provider"], "fixture-provider");
    assert_eq!(route["backend"], "codex");
    assert_eq!(route["reason"], "operator directed probe");
    assert_eq!(route["route_version"], "fixture-direct");
    assert_eq!(meta["mode"], "run");

    // The tuple reached the validator whole, and nothing resolved it first.
    let calls = DirectedFixture::wait_for(&fixture.routing_calls, "validate");
    assert!(
        calls.contains("validate --profile implement --backend codex"),
        "{calls}"
    );
    assert!(calls.contains("--model directed-model-1"), "{calls}");
    assert!(calls.contains("--effort high"), "{calls}");
    assert!(calls.contains("--provider fixture-provider"), "{calls}");
    assert!(
        calls.contains("--reason operator directed probe"),
        "{calls}"
    );
    assert!(calls.contains("--allow-experimental"), "{calls}");
    assert!(!calls.contains("resolve"), "{calls}");

    // The backend ran the named model and the ordinary artifacts exist.
    let backend = DirectedFixture::wait_for(&fixture.backend_calls, "-m directed-model-1");
    assert!(backend.contains("exec -s read-only"), "{backend}");
    let log = DirectedFixture::wait_for(
        &fixture.run_dir(&handle).join("log"),
        "directed fixture ran",
    );
    assert!(log.contains(&format!("session id: {CODEX_SESSION}")));
    let result = fixture
        .command()
        .args(["wait", &handle, "--json", "--timeout", "10"])
        .output()
        .unwrap();
    assert!(result.status.success(), "{result:?}");
    let result: serde_json::Value = serde_json::from_slice(&result.stdout).unwrap();
    assert_eq!(result["message"], "directed fixture verdict");
    assert!(result["message_unreadable"].is_null());
    assert!(!fixture.run_dir(&handle).join("report").exists());

    let status = fixture
        .command()
        .args(["status", &handle])
        .output()
        .unwrap();
    assert!(status.status.success());
    assert!(String::from_utf8_lossy(&status.stdout).contains(&handle));

    let listed = fixture.command().args(["list", "--json"]).output().unwrap();
    let listing: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    let entry = listing
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["handle"] == handle.as_str())
        .expect("the run is listed");
    assert_eq!(entry["selection_kind"], "operator-directed");
}

#[test]
fn a_resolved_profile_still_records_a_resolved_selection() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .command()
        .arg("run")
        .arg("--no-steerable")
        .args([
            "--profile",
            "implement",
            "--backend",
            "codex",
            "--sandbox",
            "read-only",
        ])
        .arg("--repo")
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "resolved launch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = fixture.handle(&output);
    let meta = fixture.meta(&handle);
    assert_eq!(meta["route"]["selection_kind"], "resolved");
    assert_eq!(meta["route"]["model"], "resolved-model-1");
    assert!(
        meta["route"].get("canonical_model").is_none(),
        "a resolved route records no named tuple: {}",
        meta["route"]
    );
    assert!(
        meta["route"].get("reason").is_none(),
        "a resolved route records no claimed instruction: {}",
        meta["route"]
    );
    assert!(fixture.routing_calls().contains("resolve implement"));
}

#[test]
fn a_prohibited_effort_refuses_before_launch() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .directed_command("directed-model-1", "max")
        .output()
        .unwrap();
    fixture.assert_refused_before_launch(
        &output,
        &["(prohibited)", "prohibited: directed-model-1 at max"],
    );
}

#[test]
fn an_unknown_model_refuses_before_launch() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .directed_command("unknown-model-9", "high")
        .output()
        .unwrap();
    fixture.assert_refused_before_launch(
        &output,
        &["(unknown-model)", "unknown model 'unknown-model-9'"],
    );
}

#[test]
fn a_variant_alongside_a_named_model_refuses_before_any_routing_call() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .directed_command("directed-model-1", "high")
        .args(["--variant", "opus"])
        .output()
        .unwrap();
    fixture.assert_refused_before_launch(&output, &["--variant", "--model"]);
    assert!(
        !fixture.routing_calls.exists(),
        "a contradictory selection reached the routing CLI: {}",
        fixture.routing_calls()
    );
}

#[test]
fn a_variant_qualified_base_profile_refuses_before_any_routing_call() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .directed_command_for_profile("implement:opus", "directed-model-1", "high")
        .output()
        .unwrap();
    fixture.assert_refused_before_launch(&output, &["base --profile", "implement:opus"]);
    assert!(
        !fixture.routing_calls.exists(),
        "a variant-qualified profile reached the routing CLI: {}",
        fixture.routing_calls()
    );
}

#[test]
fn a_partial_selection_refuses_before_any_routing_call() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .command()
        .arg("run")
        .arg("--no-steerable")
        .args([
            "--profile",
            "implement",
            "--backend",
            "codex",
            "--sandbox",
            "read-only",
        ])
        .args(["--model", "directed-model-1", "--effort", "high"])
        .arg("--repo")
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    fixture.assert_refused_before_launch(&output, &["--provider", "--reason"]);
    assert!(!fixture.routing_calls.exists());
}

#[test]
fn a_follow_up_keeps_a_directed_tuple_and_revalidates_its_fences() {
    let fixture = DirectedFixture::new();
    let first = fixture
        .directed_command("directed-model-1", "high")
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let handle = fixture.handle(&first);
    fixture.wait_for_session(&handle);

    let resumed = fixture
        .command()
        .args(["resume", "--no-steerable", &handle])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    assert!(
        resumed.status.success(),
        "directed resume failed: {}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    let resumed_handle = fixture.handle(&resumed);
    let resumed_meta = fixture.meta(&resumed_handle);
    assert_eq!(resumed_meta["mode"], "resume");
    assert_eq!(resumed_meta["parent_handle"], handle);
    let route = &resumed_meta["route"];
    assert_eq!(route["selection_kind"], "operator-directed");
    assert_eq!(route["canonical_model"], "directed-model-1");
    assert_eq!(route["backend_model"], "directed-model-1");
    assert_eq!(route["base_profile"], "implement");
    assert_eq!(route["effort"], "high");
    assert_eq!(route["provider"], "fixture-provider");
    assert_eq!(route["reason"], "operator directed probe");
    assert_eq!(
        fixture
            .routing_calls()
            .lines()
            .filter(|line| line.starts_with("validate "))
            .count(),
        2,
        "each launch validates its own tuple"
    );

    // A fence that moved since the original launch refuses the next one
    // instead of inheriting the approval it was given.
    DirectedFixture::wait_for(&fixture.backend_calls, "resume");
    fs::write(&fixture.policy_change, "prohibited now\n").unwrap();
    let calls_before = fixture.backend_calls();
    let refused = fixture
        .command()
        .args(["fork", "--no-steerable", &handle])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(stderr.contains("(prohibited)"), "{stderr}");
    assert_eq!(
        fixture.backend_calls(),
        calls_before,
        "a follow-up launched after its fence refused"
    );
}

#[test]
fn a_stored_handle_can_reselect_a_complete_directed_tuple_and_revalidates_it() {
    let fixture = DirectedFixture::new();
    let parent_handle = fixture.start_resolved_run();

    let resumed = fixture
        .command()
        .args(["resume", "--no-steerable", &parent_handle])
        .args(["--model", "directed-model-1", "--effort", "high"])
        .args(["--provider", "fixture-provider"])
        .args([
            "--reason",
            "operator directed probe",
            "--allow-experimental",
        ])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    assert!(
        resumed.status.success(),
        "directed reselection failed: {}",
        String::from_utf8_lossy(&resumed.stderr)
    );

    let handle = fixture.handle(&resumed);
    let meta = fixture.meta(&handle);
    assert_eq!(meta["mode"], "resume");
    assert_eq!(meta["parent_handle"], parent_handle);
    assert_eq!(meta["route"]["selection_kind"], "operator-directed");
    assert_eq!(meta["route"]["base_profile"], "implement");
    assert_eq!(meta["route"]["canonical_model"], "directed-model-1");
    assert_eq!(meta["route"]["effort"], "high");
    assert_eq!(meta["route"]["provider"], "fixture-provider");
    assert_eq!(meta["route"]["reason"], "operator directed probe");
    let calls = DirectedFixture::wait_for(&fixture.routing_calls, "validate");
    assert!(calls.contains("validate --profile implement --backend codex"));
    assert!(calls.contains("--model directed-model-1"));
    assert!(calls.contains("--effort high"));
    assert!(calls.contains("--provider fixture-provider"));
    assert!(calls.contains("--reason operator directed probe"));
    assert!(calls.contains("--allow-experimental"));
    assert!(
        DirectedFixture::wait_for(&fixture.backend_calls, "resume").contains("directed-model-1")
    );
}

#[test]
fn a_stored_handle_refuses_a_partial_directed_reselection_before_launch() {
    let fixture = DirectedFixture::new();
    let parent_handle = fixture.start_resolved_run();
    let backend_calls_before = fixture.backend_calls();

    let refused = fixture
        .command()
        .args(["resume", "--no-steerable", &parent_handle])
        .args(["--model", "directed-model-1", "--allow-experimental"])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    fixture.assert_stored_follow_up_refused_before_launch(
        &refused,
        &parent_handle,
        &backend_calls_before,
        &["--effort", "--provider", "--reason"],
    );
}

#[test]
fn a_stored_handle_refuses_a_variant_mixed_with_directed_reselection() {
    let fixture = DirectedFixture::new();
    let parent_handle = fixture.start_resolved_run();
    let backend_calls_before = fixture.backend_calls();

    let refused = fixture
        .command()
        .args(["resume", "--no-steerable", &parent_handle])
        .args(["--model", "directed-model-1", "--effort", "high"])
        .args(["--provider", "fixture-provider"])
        .args([
            "--reason",
            "operator directed probe",
            "--allow-experimental",
        ])
        .args(["--variant", "opus"])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    fixture.assert_stored_follow_up_refused_before_launch(
        &refused,
        &parent_handle,
        &backend_calls_before,
        &["--variant", "--model"],
    );
    assert!(
        !fixture.routing_calls().contains("validate "),
        "a contradictory selection reached agent-routing: {}",
        fixture.routing_calls()
    );
}

#[test]
fn a_prohibited_tier_on_a_stored_follow_up_refuses_before_launch() {
    let fixture = DirectedFixture::new();
    let parent_handle = fixture.start_resolved_run();
    let backend_calls_before = fixture.backend_calls();

    let refused = fixture
        .command()
        .args(["resume", "--no-steerable", &parent_handle])
        .args(["--model", "directed-model-1", "--effort", "max"])
        .args(["--provider", "fixture-provider"])
        .args([
            "--reason",
            "operator directed probe",
            "--allow-experimental",
        ])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    fixture.assert_stored_follow_up_refused_before_launch(
        &refused,
        &parent_handle,
        &backend_calls_before,
        &["(prohibited)", "prohibited: directed-model-1 at max"],
    );
}

#[test]
fn a_raw_session_resume_accepts_a_directed_tuple_and_records_its_selection() {
    let fixture = DirectedFixture::new();
    let output = fixture
        .command()
        .args(["resume", "--no-steerable", CODEX_SESSION])
        .args(["--profile", "implement", "--backend", "codex"])
        .args(["--sandbox", "read-only"])
        .args(["--model", "directed-model-1", "--effort", "high"])
        .args(["--provider", "fixture-provider"])
        .args([
            "--reason",
            "operator directed probe",
            "--allow-experimental",
        ])
        .arg("--repo")
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "directed raw-session resume failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );

    let handle = fixture.handle(&output);
    let meta = fixture.meta(&handle);
    assert_eq!(meta["mode"], "resume");
    assert_eq!(meta["session_id"], CODEX_SESSION);
    assert_eq!(meta["route"]["selection_kind"], "operator-directed");
    assert_eq!(meta["route"]["base_profile"], "implement");
    assert_eq!(meta["route"]["canonical_model"], "directed-model-1");
    assert_eq!(meta["route"]["effort"], "high");
    assert_eq!(meta["route"]["provider"], "fixture-provider");
    assert_eq!(meta["route"]["reason"], "operator directed probe");
    let calls = DirectedFixture::wait_for(&fixture.routing_calls, "validate");
    assert!(calls.contains("validate --profile implement --backend codex"));
    assert!(calls.contains("--model directed-model-1"));
    assert!(calls.contains("--effort high"));
    assert!(calls.contains("--provider fixture-provider"));
    assert!(calls.contains("--reason operator directed probe"));
    assert!(DirectedFixture::wait_for(&fixture.backend_calls, "resume").contains(CODEX_SESSION));
}

#[test]
fn a_rerun_of_a_directed_run_keeps_its_tuple_and_revalidates_it() {
    let fixture = DirectedFixture::new();
    let first = fixture
        .directed_command("directed-model-1", "high")
        .arg("--first-output-timeout")
        .arg("0")
        .env("CODEX_SILENT", "1")
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "silent directed launch failed: {}",
        String::from_utf8_lossy(&first.stderr)
    );
    let handle = fixture.handle(&first);
    // The silent backend leaves no first artifact; wait for its terminal
    // record so the rerun reads a finished run rather than a live child.
    DirectedFixture::wait_for(&fixture.backend_calls, "-m directed-model-1");

    let rerun = fixture
        .command()
        .args(["rerun", "--no-steerable", &handle])
        .output()
        .unwrap();
    assert!(
        rerun.status.success(),
        "directed rerun failed: {}",
        String::from_utf8_lossy(&rerun.stderr)
    );
    let rerun_handle = fixture.handle(&rerun);
    let meta = fixture.meta(&rerun_handle);
    assert_eq!(meta["rerouted_from"], handle);
    let route = &meta["route"];
    assert_eq!(route["selection_kind"], "operator-directed");
    assert_eq!(route["canonical_model"], "directed-model-1");
    assert_eq!(route["effort"], "high");
    assert_eq!(route["provider"], "fixture-provider");
    assert_eq!(route["base_profile"], "implement");
    assert_eq!(
        fixture
            .routing_calls()
            .lines()
            .filter(|line| line.starts_with("validate "))
            .count(),
        2,
        "a rerun validates its own tuple"
    );
}

#[test]
fn a_stable_escalation_launches_without_the_experimental_opt_in_and_records_its_placement() {
    let fixture = DirectedFixture::new();
    let output = fixture.escalation_command().output().unwrap();
    assert!(
        output.status.success(),
        "escalation launch failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let handle = fixture.handle(&output);
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        stdout.contains("selection: operator-escalation canonical_model=escalation-model-1"),
        "{stdout}"
    );
    let route = &fixture.meta(&handle)["route"];
    assert_eq!(route["selection_kind"], "operator-escalation");
    assert_eq!(route["direction"], "upgrade");
    assert_eq!(route["baseline"], "directed-model-1#high");
    assert_eq!(route["stability"], "stable");
    assert_eq!(route["base_profile"], "explore");

    let calls = DirectedFixture::wait_for(&fixture.routing_calls, "validate");
    assert!(calls.contains("--model escalation-model-1"), "{calls}");
    assert!(!calls.contains("--allow-experimental"), "{calls}");

    let listed = fixture.command().args(["list", "--json"]).output().unwrap();
    let listing: serde_json::Value = serde_json::from_slice(&listed.stdout).unwrap();
    let entry = listing
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["handle"] == handle.as_str())
        .expect("the run is listed");
    assert_eq!(entry["selection_kind"], "operator-escalation");
    assert_eq!(entry["direction"], "upgrade");
    assert_eq!(entry["baseline"], "directed-model-1#high");
}

#[test]
fn a_follow_up_revalidates_an_escalation_and_refuses_once_it_is_unseated() {
    let fixture = DirectedFixture::new();
    let first = fixture.escalation_command().output().unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let handle = fixture.handle(&first);
    fixture.wait_for_session(&handle);

    let resumed = fixture
        .command()
        .args(["resume", "--no-steerable", &handle])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    assert!(
        resumed.status.success(),
        "{}",
        String::from_utf8_lossy(&resumed.stderr)
    );
    let route = &fixture.meta(&fixture.handle(&resumed))["route"];
    assert_eq!(route["selection_kind"], "operator-escalation");
    assert_eq!(route["canonical_model"], "escalation-model-1");
    let validations: Vec<String> = fixture
        .routing_calls()
        .lines()
        .filter(|line| line.starts_with("validate "))
        .map(str::to_owned)
        .collect();
    assert_eq!(validations.len(), 2, "each launch validates its own tuple");
    assert!(
        validations
            .iter()
            .all(|line| !line.contains("--allow-experimental")),
        "a stable escalation revalidates without the opt-in: {validations:?}"
    );

    DirectedFixture::wait_for(&fixture.backend_calls, "resume");
    fs::write(&fixture.policy_change, "unseated now\n").unwrap();
    let calls_before = fixture.backend_calls();
    let refused = fixture
        .command()
        .args(["fork", "--no-steerable", &handle])
        .arg("--brief")
        .arg(&fixture.follow_up_brief)
        .output()
        .unwrap();
    assert!(!refused.status.success());
    let stderr = String::from_utf8_lossy(&refused.stderr).into_owned();
    assert!(stderr.contains("(stability)"), "{stderr}");
    assert_eq!(fixture.backend_calls(), calls_before);
}

#[test]
fn a_rerun_of_an_escalation_keeps_its_tuple() {
    let fixture = DirectedFixture::new();
    let first = fixture
        .escalation_command()
        .arg("--first-output-timeout")
        .arg("0")
        .env("CODEX_SILENT", "1")
        .output()
        .unwrap();
    assert!(
        first.status.success(),
        "{}",
        String::from_utf8_lossy(&first.stderr)
    );
    let handle = fixture.handle(&first);
    DirectedFixture::wait_for(&fixture.backend_calls, "-m escalation-model-1");

    let rerun = fixture
        .command()
        .args(["rerun", "--no-steerable", &handle])
        .output()
        .unwrap();
    assert!(
        rerun.status.success(),
        "{}",
        String::from_utf8_lossy(&rerun.stderr)
    );
    let route = &fixture.meta(&fixture.handle(&rerun))["route"];
    assert_eq!(route["selection_kind"], "operator-escalation");
    assert_eq!(route["canonical_model"], "escalation-model-1");
    assert_eq!(route["effort"], "xhigh");
}
