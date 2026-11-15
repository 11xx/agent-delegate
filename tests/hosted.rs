//! Hosted runs: a provider-supervised backend reached through an external
//! adapter. Each scenario writes a fake `hosted-provider` that records every
//! invocation, so each test reads how many create and find requests the
//! handle sent and what the run reports afterwards.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const BRIEF: &str = "Run the declared tasks in order and push the result ref.\n";

/// The variables each harness exports for the session a command runs in.
const CALLER_VARIABLES: [&str; 5] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
];

/// Resolves every profile to `fixture-model` at effort `low`.
const ROUTING: &str = r#"#!/bin/sh
set -eu
backend=claude profile=implement
while [ "$#" -gt 0 ]; do
  case "$1" in
    --backend) backend=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    *) shift ;;
  esac
done
printf '{"backend":"%s","effort":"low","model":"fixture-model","profile":"%s","provider":"fixture-provider","route_version":"fixture","stability":"stable"}\n' "$backend" "$profile"
"#;

const CREATED: &str = r#"printf '{"outcome":"created","request_id":"%s","session_id":"cse_fixture01","transport":{"kind":"claude-cli","version":"fixture"},"observed_at":"2026-10-21T00:00:00Z"}\n' "$request"; exit 0"#;
const DEDUPLICATED: &str = r#"printf '{"outcome":"deduplicated","request_id":"%s","session_id":"cse_fixture02","observed_at":"2026-10-21T00:00:00Z"}\n' "$request"; exit 0"#;
const REFUSED: &str = r#"printf '{"outcome":"refused","request_id":"%s","reason":"branch-not-on-github","observed_at":"2026-10-21T00:00:00Z"}\n' "$request"; exit 1"#;
const FAILED_SILENTLY: &str = r#"echo 'adapter crashed' >&2; exit 2"#;
const GARBAGE: &str = r#"echo 'session maybe created {'; exit 0"#;
const HANGS: &str = r#"sleep 30; exit 0"#;
/// Kills the launching agent-delegate after its attempt marker, before any
/// answer: the crash the reservation exists for.
const KILLS_LAUNCHER: &str = r#"kill -9 "$PPID"; exit 0"#;

const FOUND: &str = r#"printf '{"outcome":"found","request_id":"%s","session_id":"cse_found01","observed_at":"2026-10-21T00:00:00Z"}\n' "$request"; exit 0"#;
const ABSENT: &str = r#"printf '{"outcome":"absent","request_id":"%s","observed_at":"2026-10-21T00:00:00Z"}\n' "$request"; exit 0"#;
const UNAVAILABLE: &str = r#"printf '{"outcome":"unavailable","request_id":"%s","reason":"session-list-truncated"}\n' "$request"; exit 1"#;
const NO_FIND: &str = r#"exit 70"#;

/// Words that claim completion or a process ending. A hosted run never
/// shows them.
const COMPLETION_WORDS: [&str; 6] = [
    "completed",
    "succeeded",
    "exited",
    "exit status",
    "status 0",
    "\"status\"",
];

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    config: PathBuf,
    checkout: PathBuf,
    brief: PathBuf,
    dispatch: PathBuf,
    calls: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/hosted-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let config = root.join("config");
        let checkout = root.join("checkout");
        for dir in [&bin, &state, &config, &checkout] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, BRIEF).unwrap();
        let fixture = Self {
            dispatch: root.join("dispatch.json"),
            calls: root.join("adapter-calls"),
            root,
            bin,
            state,
            config,
            checkout,
            brief,
        };
        fixture.write_dispatch(&dispatch_record("fixture-model", "low", BRIEF));
        fixture
    }

    fn write_dispatch(&self, record: &Value) {
        fs::write(&self.dispatch, serde_json::to_vec_pretty(record).unwrap()).unwrap();
    }

    /// A fake adapter that logs `<subcommand> <request-id>` per call, keeps
    /// its argv, stdin and cwd, writes a stderr sentinel, then runs the
    /// scenario's create or find body.
    fn adapter(&self, name: &str, create: &str, find: &str) -> PathBuf {
        let path = self.root.join(format!("adapter-{name}"));
        let root = self.root.display();
        executable::write_executable(
            &path,
            format!(
                r#"#!/bin/sh
set -u
sub="$1 $2"
printf '%s\n' "$@" > "{root}/argv-$2-$$"
cat > "{root}/stdin-$2-$$"
pwd > "{root}/cwd-$2-$$"
request=""
while [ "$#" -gt 0 ]; do
  case "$1" in
    --request-id) request=$2; shift 2 ;;
    *) shift ;;
  esac
done
printf '%s %s\n' "$sub" "$request" >> "{root}/adapter-calls"
echo 'PRIVATE-STDERR-SENTINEL' >&2
case "$sub" in
  "session create")
    {create}
    ;;
  "session find")
    {find}
    ;;
esac
exit 64
"#
            ),
        );
        path
    }

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", &self.config)
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        for variable in CALLER_VARIABLES {
            command.env_remove(variable);
        }
        command
    }

    fn agent_delegate(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    /// `run --hosted` naming `adapter` on the command line.
    fn launch_with(&self, adapter: &Path, extra: &[&str]) -> Output {
        let mut command = self.command();
        command
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--hosted",
            ])
            .arg("--dispatch")
            .arg(&self.dispatch)
            .arg("--brief")
            .arg(&self.brief)
            .arg("--repo")
            .arg(&self.checkout)
            .arg("--hosted-adapter")
            .arg(adapter)
            .args(extra);
        command.output().unwrap()
    }

    fn calls(&self, subcommand: &str) -> usize {
        fs::read_to_string(&self.calls)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.starts_with(&format!("session {subcommand} ")))
            .count()
    }

    fn runs(&self) -> Vec<String> {
        let runs = self.state.join("agent-delegate/runs");
        let Ok(entries) = fs::read_dir(runs) else {
            return Vec::new();
        };
        let mut handles: Vec<String> = entries
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        handles.sort();
        handles
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.state.join("agent-delegate/runs").join(handle)
    }

    fn status_json(&self, handle: &str) -> Value {
        let output = self.agent_delegate(&["status", handle, "--json"]);
        assert!(output.status.success(), "{}", text(&output));
        serde_json::from_slice(&output.stdout).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        if !std::thread::panicking() {
            let _ = fs::remove_dir_all(&self.root);
        }
    }
}

fn text(output: &Output) -> String {
    format!(
        "status {:?}\nstdout:\n{}\nstderr:\n{}",
        output.status.code(),
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

fn handle_of(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap_or_else(|| panic!("no handle printed: {}", text(output)))
        .to_owned()
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

/// An `agent-remote-hosted-dispatch/1` record whose route requests `model`
/// at `effort` and whose opening message is `brief`.
fn dispatch_record(model: &str, effort: &str, brief: &str) -> Value {
    json!({
        "schema": "agent-remote-hosted-dispatch/1",
        "repository": {"github": "example/fixture", "fetch_url": "https://github.com/example/fixture.git"},
        "source": {
            "revision": "0123456789abcdef0123456789abcdef01234567",
            "tree": "89abcdef0123456789abcdef0123456789abcdef",
            "input_ref": "refs/heads/dispatch/fixture",
            "result_ref": "refs/heads/result/fixture"
        },
        "packet": {"files": [{"path": "brief.md", "bytes": brief.len(), "sha256": sha256(brief.as_bytes())}], "sha256": sha256(b"packet")},
        "task": {
            "opening_message": {"path": "brief.md", "sha256": sha256(brief.as_bytes())},
            "tasks": ["build", "test"],
            "stopping_condition": "both tasks pass or one fails twice",
            "receipt_path": "receipts/fixture.json"
        },
        "authority": {"writable_roots": ["src"], "external_effects": [], "publication": "none"},
        "route": {"profile": "implement", "model": model, "effort": effort, "policy_version": "fixture"},
        "budget": {"wall_seconds": 3600, "list_price_ceiling_usd": 12.5, "stop_point": "report at the ceiling — café"},
        "environment": {"id": "env_fixture", "label": "fixture"},
        "prepared": {"at": "2026-10-21T00:00:00Z"}
    })
}

/// The record's identity as Python computes it: `json.dumps` with sorted
/// keys, compact separators, UTF-8 text and no NaN.
fn python_digest(path: &Path) -> String {
    let output = Command::new("python3")
        .args([
            "-I",
            "-c",
            "import hashlib, json, sys\n\
             value = json.load(open(sys.argv[1], encoding='utf-8'))\n\
             text = json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False)\n\
             print(hashlib.sha256(text.encode('utf-8')).hexdigest())",
        ])
        .arg(path)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    String::from_utf8(output.stdout).unwrap().trim().to_owned()
}

fn assert_never_claims_completion(view: &str, what: &str) {
    let lower = view.to_lowercase();
    for word in COMPLETION_WORDS {
        assert!(
            !lower.contains(word),
            "{what} claims completion with {word:?}:\n{view}"
        );
    }
}

/// Claim: a dispatch record whose requested model or effort differs from the
/// resolved route refuses before anything is reserved or sent. Rejects a
/// launch that reserves a handle or invokes the adapter first.
#[test]
fn a_model_or_effort_mismatch_refuses_before_reservation() {
    for (model, effort) in [("other-model", "low"), ("fixture-model", "xhigh")] {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("created", CREATED, NO_FIND);
        fixture.write_dispatch(&dispatch_record(model, effort, BRIEF));
        let output = fixture.launch_with(&adapter, &[]);
        assert!(!output.status.success(), "{}", text(&output));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("refused before reservation") && stderr.contains(model),
            "{}",
            text(&output)
        );
        assert_eq!(fixture.runs(), Vec::<String>::new(), "a run was reserved");
        assert_eq!(fixture.calls("create"), 0, "the adapter was invoked");
    }
}

/// Claim: a brief that is not the dispatch record's opening message refuses
/// before reservation. Rejects sending a session a brief nobody prepared.
#[test]
fn a_brief_that_is_not_the_opening_message_refuses_before_reservation() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("created", CREATED, NO_FIND);
    fs::write(&fixture.brief, "A different task.\n").unwrap();
    let output = fixture.launch_with(&adapter, &[]);
    assert!(!output.status.success(), "{}", text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("task.opening_message.sha256"),
        "{}",
        text(&output)
    );
    assert!(fixture.runs().is_empty());
    assert_eq!(fixture.calls("create"), 0);
}

/// Claim: a record that is not a valid dispatch record refuses before
/// reservation: wrong schema, publication other than none, a result ref equal
/// to the input ref. Rejects dispatching an unvalidated record.
#[test]
fn an_invalid_dispatch_record_refuses_before_reservation() {
    let mut wrong_schema = dispatch_record("fixture-model", "low", BRIEF);
    wrong_schema["schema"] = json!("agent-remote-hosted-dispatch/0");
    let mut publication = dispatch_record("fixture-model", "low", BRIEF);
    publication["authority"]["publication"] = json!("default-branch");
    let mut same_ref = dispatch_record("fixture-model", "low", BRIEF);
    same_ref["source"]["result_ref"] = json!("refs/heads/dispatch/fixture");
    for (record, expected) in [
        (wrong_schema, "schema"),
        (publication, "publication"),
        (same_ref, "result_ref equals"),
    ] {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("created", CREATED, NO_FIND);
        fixture.write_dispatch(&record);
        let output = fixture.launch_with(&adapter, &[]);
        assert!(!output.status.success(), "{}", text(&output));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{expected}: {}",
            text(&output)
        );
        assert!(fixture.runs().is_empty());
        assert_eq!(fixture.calls("create"), 0);
    }
}

/// Claim: with no adapter configured or named, or with a relative adapter
/// path from either source, the launch refuses before reservation. Rejects
/// guessing an adapter from PATH or the working directory.
#[test]
fn a_missing_or_relative_adapter_refuses_before_reservation() {
    let fixture = Fixture::new();
    let mut command = fixture.command();
    command
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--hosted",
        ])
        .arg("--dispatch")
        .arg(&fixture.dispatch)
        .arg("--brief")
        .arg(&fixture.brief)
        .arg("--repo")
        .arg(&fixture.checkout);
    let output = command.output().unwrap();
    assert!(!output.status.success(), "{}", text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("no hosted adapter is configured"),
        "{}",
        text(&output)
    );

    fs::create_dir_all(fixture.config.join("agent-delegate")).unwrap();
    fs::write(
        fixture.config.join("agent-delegate/config.json"),
        r#"{"hosted_adapter":"bin/hosted-provider"}"#,
    )
    .unwrap();
    let output = command.output().unwrap();
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("must be an absolute path"),
        "{}",
        text(&output)
    );

    let output = fixture.launch_with(Path::new("bin/hosted-provider"), &[]);
    assert!(
        String::from_utf8_lossy(&output.stderr)
            .contains("--hosted-adapter must be an absolute path"),
        "{}",
        text(&output)
    );
    assert!(fixture.runs().is_empty());
}

/// Claim: `hosted_adapter` in config.json is the adapter unless
/// `--hosted-adapter` names another, and the resolved path is recorded.
/// Rejects ignoring the configuration or the override.
#[test]
fn the_configured_adapter_runs_unless_the_flag_overrides_it() {
    let fixture = Fixture::new();
    let configured = fixture.adapter("configured", CREATED, NO_FIND);
    fs::create_dir_all(fixture.config.join("agent-delegate")).unwrap();
    fs::write(
        fixture.config.join("agent-delegate/config.json"),
        serde_json::to_vec(&json!({"memory_max": "6G", "hosted_adapter": configured})).unwrap(),
    )
    .unwrap();
    let mut command = fixture.command();
    command
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--hosted",
        ])
        .arg("--dispatch")
        .arg(&fixture.dispatch)
        .arg("--brief")
        .arg(&fixture.brief)
        .arg("--repo")
        .arg(&fixture.checkout);
    let output = command.output().unwrap();
    assert!(output.status.success(), "{}", text(&output));
    let status = fixture.status_json(&handle_of(&output));
    assert_eq!(status["adapter"], json!(configured));

    // The first record is dispatched, so the override launches a new one.
    let mut record = dispatch_record("fixture-model", "low", BRIEF);
    record["prepared"]["at"] = json!("2026-10-21T01:00:00Z");
    fixture.write_dispatch(&record);
    let named = fixture.adapter("named", DEDUPLICATED, NO_FIND);
    let output = fixture.launch_with(&named, &[]);
    assert!(output.status.success(), "{}", text(&output));
    let status = fixture.status_json(&handle_of(&output));
    assert_eq!(status["adapter"], json!(named));
}

/// Claim: `created` and `deduplicated` answers make the run dispatched with
/// the provider session, the request ID derived from the handle, the dispatch
/// record's canonical digest, the adapter path and the observation time.
/// Rejects a dispatched run without its session, or a digest other than the
/// record's canonical identity.
#[test]
fn created_and_deduplicated_become_dispatched() {
    for (body, session) in [(CREATED, "cse_fixture01"), (DEDUPLICATED, "cse_fixture02")] {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("success", body, NO_FIND);
        let output = fixture.launch_with(&adapter, &[]);
        assert!(output.status.success(), "{}", text(&output));
        let handle = handle_of(&output);
        let status = fixture.status_json(&handle);
        assert_eq!(status["schema"], "agent-delegate-hosted-status/1");
        assert_eq!(status["state"], "dispatched", "{status}");
        assert_eq!(status["provider_session_id"], session);
        assert_eq!(status["request_id"], format!("agent-delegate-{handle}"));
        assert_eq!(status["dispatch_digest"], python_digest(&fixture.dispatch));
        assert_eq!(status["adapter"], json!(adapter));
        assert!(status["last_observed_at"].is_string(), "{status}");
        assert_eq!(status["settled_by"]["command"], "create");
        assert_eq!(fixture.calls("create"), 1);
        assert!(handle.starts_with("hosted-"), "{handle}");
    }
}

/// Claim: a `refused` answer makes the run refused, keeps the adapter's
/// classified reason and exits 2. Rejects treating a refusal as uncertain or
/// dispatched.
#[test]
fn refused_becomes_refused() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("refused", REFUSED, NO_FIND);
    let output = fixture.launch_with(&adapter, &[]);
    assert_eq!(output.status.code(), Some(2), "{}", text(&output));
    let status = fixture.status_json(&handle_of(&output));
    assert_eq!(status["state"], "refused", "{status}");
    assert_eq!(status["settled_by"]["outcome"], "refused");
    assert_eq!(status["settled_by"]["detail"], "branch-not-on-github");
    assert!(status.get("provider_session_id").is_none());
    assert_eq!(fixture.calls("create"), 1);
}

/// Claim: an adapter that exits nonzero without a document, prints garbage,
/// or outlives its bound leaves the run uncertain with the reason, exits 3,
/// and sends one create. Rejects reading any of them as dispatched, refused
/// or not-created.
#[test]
fn unsettled_answers_become_uncertain() {
    for (body, reason, extra) in [
        (FAILED_SILENTLY, "no-document", &[][..]),
        (GARBAGE, "unparseable-document", &[][..]),
        (HANGS, "adapter-timeout", &["--hosted-timeout", "1"][..]),
    ] {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("unsettled", body, NO_FIND);
        let output = fixture.launch_with(&adapter, extra);
        assert_eq!(output.status.code(), Some(3), "{reason}: {}", text(&output));
        let status = fixture.status_json(&handle_of(&output));
        assert_eq!(status["state"], "uncertain", "{reason}: {status}");
        assert_eq!(status["settled_by"]["reason"], reason, "{status}");
        assert!(status.get("provider_session_id").is_none());
        assert_eq!(
            status["next"],
            format!(
                "agent-delegate reconcile {}",
                status["handle"].as_str().unwrap()
            )
        );
        assert_eq!(fixture.calls("create"), 1, "{reason}");
    }
}

/// Claim: a launcher killed after its durable attempt marker and before the
/// adapter's answer leaves a run that reads uncertain, and neither a second
/// launch of the same record nor any other command sends another create.
/// Rejects a reservation that is lost, read as reserved or not-created, or
/// re-sent.
#[test]
fn a_crash_after_the_attempt_marker_reads_uncertain_and_never_creates_again() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("crash", KILLS_LAUNCHER, FOUND);
    let output = fixture.launch_with(&adapter, &[]);
    assert!(!output.status.success(), "{}", text(&output));
    assert_eq!(fixture.calls("create"), 1);
    let runs = fixture.runs();
    assert_eq!(
        runs.len(),
        1,
        "the reservation was not durable before the adapter ran"
    );
    let handle = runs[0].clone();
    let meta: Value =
        serde_json::from_slice(&fs::read(fixture.run_dir(&handle).join("meta.json")).unwrap())
            .unwrap();
    assert_eq!(meta["hosted"]["state"], "reserved");
    assert!(meta["hosted"]["attempt_started_at"].is_string(), "{meta}");

    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "uncertain", "{status}");
    assert_eq!(status["state_reason"], "attempt-without-answer");

    let second = fixture.launch_with(&adapter, &[]);
    assert!(!second.status.success(), "{}", text(&second));
    assert!(
        String::from_utf8_lossy(&second.stderr).contains(&handle),
        "the refusal names the uncertain run: {}",
        text(&second)
    );
    for args in [
        vec!["status", handle.as_str()],
        vec!["list", "--json"],
        vec!["list", "--summary"],
        vec!["dash", "--once", "--all"],
        vec!["wait", handle.as_str()],
        vec!["cancel", handle.as_str()],
        vec!["rerun", handle.as_str()],
    ] {
        fixture.agent_delegate(&args);
    }
    assert_eq!(fixture.calls("create"), 1, "a command sent another create");

    let output = fixture.agent_delegate(&["reconcile", &handle]);
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(fixture.calls("create"), 1, "reconcile sent a create");
    assert_eq!(fixture.calls("find"), 1);
    assert_eq!(fixture.status_json(&handle)["state"], "dispatched");
}

/// Claim: reconcile settles an uncertain run with one find: `found` becomes
/// dispatched, recording that reconciliation established it; `absent`
/// becomes not-created; `unavailable` leaves it uncertain and exits 3. It
/// never sends a create, and it refuses a run that is not uncertain. Rejects
/// a reconcile that creates, guesses, or overwrites a settled run.
#[test]
fn reconcile_found_absent_and_unavailable() {
    for (find, state, session) in [
        (FOUND, "dispatched", Some("cse_found01")),
        (ABSENT, "not-created", None),
        (UNAVAILABLE, "uncertain", None),
    ] {
        let fixture = Fixture::new();
        let adapter = fixture.adapter("reconcile", GARBAGE, find);
        let handle = handle_of(&fixture.launch_with(&adapter, &[]));
        let output = fixture.agent_delegate(&["reconcile", &handle, "--json"]);
        let expected_code = if state == "uncertain" { 3 } else { 0 };
        assert_eq!(
            output.status.code(),
            Some(expected_code),
            "{}",
            text(&output)
        );
        let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(answer["state"], state, "{answer}");
        let status = fixture.status_json(&handle);
        assert_eq!(status["state"], state);
        assert_eq!(status["settled_by"]["command"], "find", "{status}");
        assert_eq!(status["observations"].as_array().unwrap().len(), 2);
        assert_eq!(
            status.get("provider_session_id").and_then(Value::as_str),
            session
        );
        if state != "uncertain" {
            let again = fixture.agent_delegate(&["reconcile", &handle]);
            assert!(!again.status.success(), "{}", text(&again));
            assert!(String::from_utf8_lossy(&again.stderr).contains("not uncertain"));
            assert_eq!(fixture.calls("find"), 1);
        }
        assert_eq!(fixture.calls("create"), 1, "reconcile sent a create");
    }
}

/// Claim: a record whose run is dispatched or uncertain cannot be launched
/// again, while one whose run reconciled to not-created can, as a new run
/// with its own request ID. Rejects a second session for one record, and a
/// handle stuck forever after a settled failure.
#[test]
fn a_record_launches_again_only_after_its_run_reads_not_created() {
    let fixture = Fixture::new();
    let dispatched = fixture.adapter("dispatched", CREATED, NO_FIND);
    let first = handle_of(&fixture.launch_with(&dispatched, &[]));
    let again = fixture.launch_with(&dispatched, &[]);
    assert!(!again.status.success(), "{}", text(&again));
    assert!(String::from_utf8_lossy(&again.stderr).contains(&first));
    assert_eq!(fixture.calls("create"), 1);

    let mut record = dispatch_record("fixture-model", "low", BRIEF);
    record["prepared"]["at"] = json!("2026-10-21T02:00:00Z");
    fixture.write_dispatch(&record);
    let uncertain = fixture.adapter("uncertain", GARBAGE, ABSENT);
    let second = handle_of(&fixture.launch_with(&uncertain, &[]));
    assert!(!fixture.launch_with(&uncertain, &[]).status.success());
    assert_eq!(fixture.calls("create"), 2);
    assert!(fixture
        .agent_delegate(&["reconcile", &second])
        .status
        .success());
    let third = fixture.launch_with(&dispatched, &[]);
    assert!(third.status.success(), "{}", text(&third));
    let third = handle_of(&third);
    assert_ne!(third, second);
    assert_eq!(
        fixture.status_json(&third)["request_id"],
        format!("agent-delegate-{third}")
    );
    assert_eq!(fixture.calls("create"), 3);
}

/// Claim: follow-up, steer and cancel, and every other command that would
/// act on, restart or collect a run through local machinery, refuse a hosted
/// run with a message naming what is missing, steering and cancelling a
/// hosted session, and never fall back to local-process behavior. Rejects a
/// cancel that writes an exit or a follow-up that starts a local run.
#[test]
fn steering_and_restarting_commands_refuse_a_hosted_run() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("dispatched", CREATED, NO_FIND);
    let handle = handle_of(&fixture.launch_with(&adapter, &[]));
    let brief = fixture.brief.to_string_lossy().into_owned();
    for args in [
        vec!["follow-up", handle.as_str(), "--brief", brief.as_str()],
        vec!["steer", handle.as_str(), "--message", "faster"],
        vec!["cancel", handle.as_str()],
        vec!["ack", "--consumer", "fixture", "--run", handle.as_str()],
        vec![
            "watch",
            handle.as_str(),
            "--notify",
            "019f0000-0000-7000-8000-000000000001",
        ],
        vec!["wait-any", "--run", handle.as_str(), "--timeout", "1"],
        vec!["resume", handle.as_str(), "--brief", brief.as_str()],
        vec!["fork", handle.as_str(), "--brief", brief.as_str()],
        vec!["exchange", handle.as_str()],
    ] {
        let output = fixture.agent_delegate(&args);
        assert!(!output.status.success(), "{args:?}: {}", text(&output));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("steering and cancelling a hosted session are not built"),
            "{args:?}: {}",
            text(&output)
        );
    }
    let rerun = fixture.agent_delegate(&["rerun", &handle]);
    assert!(!rerun.status.success());
    assert!(String::from_utf8_lossy(&rerun.stderr).contains("new explicit run --hosted"));
    assert!(
        !fixture.run_dir(&handle).join("exit").exists(),
        "an exit was written"
    );
    assert!(!fixture.run_dir(&handle).join("events.jsonl").exists());
    assert_eq!(fixture.runs().len(), 1, "a local follow-up run was started");
    assert_eq!(fixture.calls("create"), 1);
    assert_eq!(fixture.status_json(&handle)["state"], "dispatched");

    // Selection by caller session leaves a hosted run out rather than
    // waiting on an event stream it does not have.
    let events = fixture.agent_delegate(&["events"]);
    assert!(events.status.success(), "{}", text(&events));
    assert!(events.stdout.is_empty(), "{}", text(&events));
}

/// Claim: status, list, the summary and dash show a hosted run's state
/// distinctly and never report completion, success, an exit or a process
/// exit status. Rejects a dispatched session read as a finished task.
#[test]
fn status_list_and_dash_never_report_completion() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("dispatched", CREATED, NO_FIND);
    let handle = handle_of(&fixture.launch_with(&adapter, &[]));
    let views = [
        (vec!["status", handle.as_str()], "hosted state: dispatched"),
        (vec!["status"], "hosted state: dispatched"),
        (
            vec!["status", handle.as_str(), "--json"],
            "\"state\":\"dispatched\"",
        ),
        (vec!["list"], "state=hosted:dispatched"),
        (vec!["list", "--json"], "\"hosted_state\": \"dispatched\""),
        (vec!["list", "--summary"], "1 hosted"),
        (vec!["dash", "--once", "--all"], "dispatched"),
    ];
    for (args, expected) in views {
        let output = fixture.agent_delegate(&args);
        assert!(output.status.success(), "{args:?}: {}", text(&output));
        let view = String::from_utf8_lossy(&output.stdout);
        assert!(
            view.contains(expected),
            "{args:?} lacks {expected:?}:\n{view}"
        );
        assert_never_claims_completion(&view, &format!("{args:?}"));
    }
    let summary: Value = serde_json::from_slice(
        &fixture
            .agent_delegate(&["list", "--summary", "--json"])
            .stdout,
    )
    .unwrap();
    assert_eq!(summary["running"], 0, "{summary}");
    assert_eq!(summary["hosted"], 1, "{summary}");
}

/// Claim: the adapter runs from an argv with stdin closed, in the checkout,
/// and its stderr is retained privately and never echoed into status.
/// Rejects a shell string, an inherited stdin, or adapter diagnostics in the
/// run's public views.
#[test]
fn the_adapter_gets_an_argv_closed_stdin_and_private_stderr() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("argv", CREATED, NO_FIND);
    let output = fixture.launch_with(&adapter, &[]);
    assert!(output.status.success(), "{}", text(&output));
    let handle = handle_of(&output);
    let run = fixture.run_dir(&handle);
    let kept = |prefix: &str| {
        fs::read_dir(&fixture.root)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .find(|path| {
                path.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(prefix)
            })
            .unwrap_or_else(|| panic!("no {prefix} file"))
    };
    let argv = fs::read_to_string(kept("argv-create-")).unwrap();
    let checkout = fs::canonicalize(&fixture.checkout).unwrap();
    assert_eq!(
        argv.lines().collect::<Vec<_>>(),
        vec![
            "session".to_owned(),
            "create".to_owned(),
            "--dispatch".to_owned(),
            run.join("dispatch.json").to_string_lossy().into_owned(),
            "--request-id".to_owned(),
            format!("agent-delegate-{handle}"),
            "--checkout".to_owned(),
            checkout.to_string_lossy().into_owned(),
        ]
    );
    assert_eq!(fs::read(kept("stdin-create-")).unwrap(), b"");
    assert_eq!(
        fs::read_to_string(kept("cwd-create-")).unwrap().trim(),
        checkout.to_string_lossy()
    );
    assert_eq!(
        fs::read(run.join("dispatch.json")).unwrap(),
        fs::read(&fixture.dispatch).unwrap(),
        "the adapter is handed the validated record's bytes"
    );

    let stderr = run.join("hosted-create-1.stderr");
    assert_eq!(
        fs::read_to_string(&stderr).unwrap(),
        "PRIVATE-STDERR-SENTINEL\n"
    );
    assert_eq!(
        fs::metadata(&stderr).unwrap().permissions().mode() & 0o777,
        0o600
    );
    for args in [
        vec!["status", handle.as_str()],
        vec!["status", handle.as_str(), "--json"],
        vec!["list", "--json"],
        vec!["dash", "--once", "--all"],
    ] {
        let output = fixture.agent_delegate(&args);
        assert!(
            !String::from_utf8_lossy(&output.stdout).contains("PRIVATE-STDERR-SENTINEL"),
            "{args:?} echoed adapter stderr"
        );
    }
    assert!(
        !String::from_utf8_lossy(&output.stdout).contains("PRIVATE-STDERR-SENTINEL")
            && !String::from_utf8_lossy(&output.stderr).contains("PRIVATE-STDERR-SENTINEL"),
        "the launch echoed adapter stderr"
    );
}

/// Claim: `--arc` on a hosted launch refuses before reservation with a
/// message, and options that shape a local process refuse rather than being
/// ignored. Rejects an Arc dispatch left open forever, or a silently dropped
/// option.
#[test]
fn arc_and_local_process_options_refuse_a_hosted_launch() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("created", CREATED, NO_FIND);
    for (extra, expected) in [
        (&["--arc"][..], "--hosted refuses --arc"),
        (&["--steerable"][..], "--hosted refuses --steerable"),
        (&["--memory-max", "1G"][..], "--hosted refuses --memory-max"),
    ] {
        let output = fixture.launch_with(&adapter, extra);
        assert!(!output.status.success(), "{}", text(&output));
        assert!(
            String::from_utf8_lossy(&output.stderr).contains(expected),
            "{}",
            text(&output)
        );
    }
    let output = fixture
        .command()
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "codex",
            "--hosted",
        ])
        .arg("--dispatch")
        .arg(&fixture.dispatch)
        .arg("--brief")
        .arg(&fixture.brief)
        .arg("--hosted-adapter")
        .arg(&adapter)
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&output.stderr).contains("--hosted requires --backend claude"));
    assert!(fixture.runs().is_empty());
    assert_eq!(fixture.calls("create"), 0);
}

/// Claim: the guide's hosted topic, the backend contracts and the manual state
/// the hosted backend's contract: its states and their meanings,
/// reconciliation, watching, its exit statuses including the
/// cannot-be-observed one, and what still refuses and why. Rejects a guide
/// that leaves a caller to guess what dispatched or turn-ended means.
#[test]
fn the_guide_states_the_hosted_contract() {
    let single = |bytes: &[u8]| {
        String::from_utf8_lossy(bytes)
            .split_whitespace()
            .collect::<Vec<_>>()
            .join(" ")
    };
    let guide = single(
        &Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .args(["guide", "hosted"])
            .output()
            .unwrap()
            .stdout,
    );
    let backends = single(
        &Command::new(env!("CARGO_BIN_EXE_agent-delegate"))
            .arg("backends")
            .output()
            .unwrap()
            .stdout,
    );
    let readme =
        single(&fs::read(Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/manual.md")).unwrap());
    for required in [
        "run --profile P --backend claude --hosted --dispatch FILE --brief FILE",
        "reserved the record is reserved; no create request was sent",
        "uncertain a create may have reached the provider",
        "dispatched the provider accepted the session; work proceeds remotely, awaiting collection. Never completion, task success or delivery.",
        "refused the provider or its CLI definitively created no session",
        "not-created no session exists",
        "reconcile HANDLE settles an uncertain run",
        "found becomes dispatched, absent not-created, and unavailable leaves it uncertain",
        "turn-ended the session went idle after a result newer than every input, and that result was not an error. Never task success or delivery: collection decides the work's outcome.",
        "turn-failed the same, with the newest result an error (is_error true)",
        "archived the session was archived before a turn ended",
        "hosted-provider session observe --session-id ID --after CURSOR",
        "turn-ended returns 0 and turn-failed 1, as exited with that status; archived returns 126 as executor-lost; refused and not-created return 126 as launch-failed",
        "69, the cannot-be-observed status, means the watcher stopped and the run stays dispatched",
        "five unavailable answers in a row",
        "wait and follow refuse it with 69, and an uncertain one names reconcile",
        "cancel, steer, follow-up, exchange, resume, fork, watch, wait-any and ack refuse a hosted run: steering and cancelling a hosted session are not built",
        "events --pending --run reads a hosted run's recorded event log and calls no provider",
        "--arc refuses",
        "hosted_adapter in config.json",
    ] {
        assert!(guide.contains(required), "guide is missing {required:?}");
    }
    for required in [
        "claude --hosted",
        "<adapter> session create --dispatch <run>/dispatch.json --request-id agent-delegate-<handle> --checkout <repo>",
        "an attempt without an answer reads uncertain",
        "<adapter> session observe --session-id <id> --after <cursor> every --poll-seconds until turn-ended, turn-failed or archived",
    ] {
        assert!(backends.contains(required), "backends is missing {required:?}");
    }
    for required in [
        "## Hosted runs",
        "| `dispatched` | The provider accepted the session and work proceeds remotely, awaiting collection. It is never completion, task success or delivery. |",
        "`reconcile HANDLE` settles an uncertain run",
        "| `turn-ended` | The session went idle after a result newer than every input, and that result was not an error. It is never task success or delivery: collection decides the work's outcome. |",
        "| `archived` | `executor-lost` | `126` |",
        "`69` means the run cannot be observed.",
        "steering and cancelling a hosted session are not built",
        "`--arc` refuses with `--hosted`",
    ] {
        assert!(readme.contains(required), "manual is missing {required:?}");
    }
}

/// Claim: final hosted status, events and follow report provider lifecycle
/// outcomes with typed unsupported conversation availability and no report
/// file. Rejects inventing assistant text from provider result metadata or
/// treating unavailable native recordings as an unknown provider outcome.
#[test]
fn hosted_terminal_results_name_the_provider_only_recording_without_a_report() {
    let fixture = Fixture::new();
    let adapter = fixture.adapter("refused", REFUSED, NO_FIND);
    let output = fixture.launch_with(&adapter, &[]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let handle = handle_of(&output);
    assert!(!fixture.run_dir(&handle).join("report").exists());
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "refused");
    assert!(status["message"].is_null());
    assert_eq!(status["message_unreadable"]["state"], "unsupported");
    let output = fixture.agent_delegate(&["follow", &handle, "--json"]);
    assert_eq!(output.status.code(), Some(126), "{output:?}");
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let summary = rows.iter().find(|row| row["kind"] == "summary").unwrap();
    assert!(summary["message"].is_null());
    assert_eq!(summary["message_unreadable"]["state"], "unsupported");
    assert!(summary.get("report_path").is_none());
    let output = fixture.agent_delegate(&["events", "--run", &handle]);
    assert!(output.status.success(), "{output:?}");
    let rows: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let terminal = rows
        .iter()
        .find(|row| agent_delegate::events::is_terminal(row["kind"].as_str().unwrap()))
        .unwrap();
    assert_eq!(terminal["schema"], "agent-delegate-run-event/4");
    assert!(terminal["data"]["message"].is_null());
    assert_eq!(
        terminal["data"]["message_unreadable"]["state"],
        "unsupported"
    );
    assert!(terminal["data"].get("report_path").is_none());
}
