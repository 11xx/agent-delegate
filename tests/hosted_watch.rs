//! Watching a dispatched hosted run. Each scenario writes a fake
//! `hosted-provider` that answers `session create` and `find` once and then
//! successive `session observe` documents from a scenario file, counting its
//! invocations and keeping each argv, so each test reads how many reads the
//! watcher made, with which cursor, and what the run reports afterwards.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::ffi::OsString;
use std::fs;
use std::os::fd::AsRawFd;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);
static RECORD_COUNTER: AtomicUsize = AtomicUsize::new(0);

const BRIEF: &str = "Run the declared tasks in order and push the result ref.\n";
const SESSION: &str = "session_fixture01";
const CALLER: &str = "019f0000-0000-7000-8000-00000000c0de";

/// The variables each harness exports for the session a command runs in.
const CALLER_VARIABLES: [&str; 6] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
    "ANTIGRAVITY_CONVERSATION_ID",
];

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

/// The fake adapter. `scenario.json` beside it names the create and find
/// answers and the observe steps; observe call N answers step N, or the last
/// step once they run out. A step is a session status and the session's
/// whole event list, from which the answer reports the events above
/// `--after`, at most `page` of them; or `unavailable` with a reason; or a
/// `raw` document; and it may `sleep` first.
const ADAPTER: &str = r#"
import fcntl, json, os, sys, time
root = os.path.dirname(os.path.abspath(__file__))
args = sys.argv[1:]
sub = " ".join(args[:2])
def value(flag, default=None):
    return args[args.index(flag) + 1] if flag in args else default
stdin = sys.stdin.read()
with open(os.path.join(root, "adapter.lock"), "a") as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    counter = os.path.join(root, "count-" + (args[1] if len(args) > 1 else "none"))
    number = int(open(counter).read()) if os.path.exists(counter) else 0
    with open(counter, "w") as out:
        out.write(str(number + 1))
    with open(os.path.join(root, "calls.jsonl"), "a") as calls:
        calls.write(json.dumps({"sub": sub, "args": args, "n": number, "stdin": stdin, "at": time.time()}) + "\n")
scenario = json.load(open(os.path.join(root, "scenario.json")))
SCHEMA = "agent-remote-hosted-provider/1"
def answer(document, code):
    document = dict({"schema": SCHEMA, "command": sub, "observed_at": "2026-10-21T00:00:00Z"}, **document)
    print(json.dumps(document))
    sys.exit(code)
if sub == "session create":
    request = value("--request-id")
    create = scenario.get("create", "created")
    if create == "refused":
        answer({"outcome": "refused", "request_id": request, "reason": "branch-not-on-github"}, 1)
    if create == "garbage":
        print("session maybe created {")
        sys.exit(0)
    answer({"outcome": "created", "request_id": request, "session_id": scenario.get("session_id", "session_fixture01")}, 0)
if sub == "session find":
    answer({"outcome": "absent", "request_id": value("--request-id")}, 0)
if sub == "session observe":
    steps = scenario["observe"]
    step = steps[min(number, len(steps) - 1)]
    time.sleep(step.get("sleep", 0))
    if "raw" in step:
        print(json.dumps(step["raw"]))
        sys.exit(step.get("exit", 0))
    if "unavailable" in step:
        answer({"outcome": "unavailable", "reason": step["unavailable"]}, 1)
    after = int(value("--after", "0"))
    events = [event for event in step["events"] if event["seq"] > after]
    complete = True
    page = step.get("page")
    if page is not None and len(events) > page:
        events, complete = events[:page], False
    def highest(kind):
        seqs = [event["seq"] for event in events if event["kind"] == kind]
        return max(seqs) if seqs else None
    results = [event for event in events if event["kind"] == "result"]
    listed = []
    for event in events:
        listed.append(dict({"at": None, "type": "fixture", "subtype": None}, **event))
    answer({"outcome": "observed", "session_id": "cse_" + value("--session-id").split("_", 1)[1],
            "session": {"session_status": step["status"], "last_event_at": None, "usage": step.get("usage")},
            "events": listed,
            "latest": {"input_seq": highest("input"), "result_seq": highest("result"),
                       "result": results[-1]["result"] if results else None},
            "cursor": events[-1]["seq"] if events else after, "complete": complete}, 0)
sys.exit(64)
"#;

/// Words that claim completion or a process ending. A hosted run's status,
/// list and dash views never show them.
const COMPLETION_WORDS: [&str; 6] = [
    "completed",
    "succeeded",
    "exited",
    "exit status",
    "status 0",
    "\"status\"",
];

fn python() -> PathBuf {
    std::env::split_paths(&std::env::var_os("PATH").unwrap())
        .map(|directory| directory.join("python3"))
        .find(|candidate| candidate.is_file())
        .expect("python3 on PATH")
}

fn sha256(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

fn input(seq: u64) -> Value {
    json!({"seq": seq, "kind": "input"})
}

fn output(seq: u64) -> Value {
    json!({"seq": seq, "kind": "output"})
}

fn result(seq: u64, is_error: bool) -> Value {
    json!({"seq": seq, "kind": "result", "result": {"subtype": if is_error { "error_during_execution" } else { "success" },
        "is_error": is_error, "num_turns": 2, "duration_ms": 1200, "total_cost_usd": 0.25}})
}

fn step(status: &str, events: &[Value]) -> Value {
    json!({"status": status, "events": events})
}

fn unavailable(reason: &str) -> Value {
    json!({"unavailable": reason})
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    config: PathBuf,
    checkout: PathBuf,
    brief: PathBuf,
    dispatch: PathBuf,
    adapter: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/hosted-watch-tests-{}-{}",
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
        let adapter = root.join("hosted-provider");
        executable::write_executable(&adapter, format!("#!{} -I\n{ADAPTER}", python().display()));
        Self {
            dispatch: root.join("dispatch.json"),
            root,
            bin,
            state,
            config,
            checkout,
            brief,
            adapter,
        }
    }

    /// Answer observe calls with `steps` from the next call on.
    fn observe(&self, steps: Vec<Value>) {
        self.scenario(json!({"observe": steps}));
    }

    fn scenario(&self, scenario: Value) {
        let mut scenario = scenario;
        if scenario.get("observe").is_none() {
            scenario["observe"] = json!([unavailable("fixture-has-no-observe-steps")]);
        }
        let _ = fs::remove_file(self.root.join("count-observe"));
        fs::write(
            self.root.join("scenario.json"),
            serde_json::to_vec(&scenario).unwrap(),
        )
        .unwrap();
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

    /// Launch a hosted run dispatched by the caller session [`CALLER`] whose
    /// create answers `create`, and return its handle.
    fn launch(&self, create: &str) -> String {
        self.scenario(json!({"create": create}));
        fs::write(
            &self.dispatch,
            serde_json::to_vec_pretty(&dispatch_record()).unwrap(),
        )
        .unwrap();
        let output = self
            .command()
            .env("CLAUDE_CODE_SESSION_ID", CALLER)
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
            .arg(&self.adapter)
            .output()
            .unwrap();
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap_or_else(|| panic!("no handle printed: {}", text(&output)))
            .to_owned()
    }

    /// A dispatched run whose observe calls answer `steps`.
    fn dispatched(&self, steps: Vec<Value>) -> String {
        let handle = self.launch("created");
        assert_eq!(self.status_json(&handle)["state"], "dispatched");
        self.observe(steps);
        handle
    }

    /// Every observe call so far, in order.
    fn observe_calls(&self) -> Vec<Value> {
        fs::read_to_string(self.root.join("calls.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .filter(|call| call["sub"] == "session observe")
            .collect()
    }

    fn afters(&self) -> Vec<u64> {
        self.observe_calls()
            .iter()
            .map(|call| {
                let args: Vec<&str> = call["args"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|arg| arg.as_str().unwrap())
                    .collect();
                let at = args.iter().position(|arg| *arg == "--after").unwrap();
                args[at + 1].parse().unwrap()
            })
            .collect()
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.state.join("agent-delegate/runs").join(handle)
    }

    fn status_json(&self, handle: &str) -> Value {
        let output = self.agent_delegate(&["status", handle, "--json"]);
        assert!(output.status.success(), "{}", text(&output));
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// The events `events --run` prints.
    fn events(&self, handle: &str) -> Vec<Value> {
        let output = self.agent_delegate(&["events", "--run", handle]);
        assert!(output.status.success(), "{}", text(&output));
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect()
    }

    /// Run a command that must end by itself within `limit`.
    fn bounded(&self, args: &[&str], limit: Duration) -> Output {
        let mut child = self
            .command()
            .args(args)
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let deadline = Instant::now() + limit;
        while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(50));
        }
        if child.try_wait().unwrap().is_none() {
            child.kill().unwrap();
            panic!("{args:?} did not end within {limit:?}");
        }
        child.wait_with_output().unwrap()
    }

    fn wait(&self, handle: &str, extra: &[&str]) -> Output {
        let mut args = vec!["wait", handle, "--poll-seconds", "1"];
        args.extend_from_slice(extra);
        self.agent_delegate(&args)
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

/// A dispatch record of its own: a record another run holds refuses a
/// second launch.
fn dispatch_record() -> Value {
    let nonce = RECORD_COUNTER.fetch_add(1, Ordering::Relaxed);
    json!({
        "schema": "agent-remote-hosted-dispatch/1",
        "repository": {"github": "example/fixture", "fetch_url": "https://github.com/example/fixture.git"},
        "source": {
            "revision": "0123456789abcdef0123456789abcdef01234567",
            "tree": "89abcdef0123456789abcdef0123456789abcdef",
            "input_ref": "refs/heads/dispatch/fixture",
            "result_ref": "refs/heads/result/fixture"
        },
        "packet": {"files": [{"path": "brief.md", "bytes": BRIEF.len(), "sha256": sha256(BRIEF.as_bytes())}], "sha256": sha256(b"packet")},
        "task": {
            "opening_message": {"path": "brief.md", "sha256": sha256(BRIEF.as_bytes())},
            "tasks": ["build", "test"],
            "stopping_condition": "both tasks pass",
            "receipt_path": "receipts/fixture.json"
        },
        "authority": {"writable_roots": ["src"], "external_effects": [], "publication": "none"},
        "route": {"profile": "implement", "model": "fixture-model", "effort": "low", "policy_version": "fixture"},
        "budget": {"wall_seconds": 3600},
        "environment": {"id": "env_fixture", "label": "fixture"},
        "prepared": {"at": "2026-10-21T00:00:00Z", "nonce": nonce}
    })
}

fn terminal_kinds(events: &[Value]) -> Vec<String> {
    events
        .iter()
        .map(|event| event["kind"].as_str().unwrap().to_owned())
        .filter(|kind| {
            matches!(
                kind.as_str(),
                "exited" | "cancelled" | "launch-failed" | "executor-lost"
            )
        })
        .collect()
}

fn kinds(events: &[Value], kind: &str) -> usize {
    events.iter().filter(|event| event["kind"] == kind).count()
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

/// Claim: a session that is idle before any result keeps the run
/// dispatched, and `wait --timeout` then exits 124 leaving it dispatched.
/// Rejects ending a turn on idleness alone.
#[test]
fn an_idle_session_with_no_result_stays_dispatched() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![step("idle", &[input(1)])]);
    let output = fixture.wait(&handle, &["--timeout", "2"]);
    assert_eq!(output.status.code(), Some(124), "{}", text(&output));
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "dispatched", "{status}");
    assert_eq!(status["watch"]["session_status"], "idle");
    assert_eq!(status["watch"]["input_seq"], 1);
    assert!(status["watch"].get("result_seq").is_none(), "{status}");
    assert!(!fixture.observe_calls().is_empty());
}

/// Claim: input, then output, then a result, then idle ends the turn: wait
/// exits 0, the state is turn-ended, and the observe answer that settled it
/// is named; the same with an error result is turn-failed and exits 1.
/// Rejects ending before the session is idle, or reading an error result as
/// a clean turn.
#[test]
fn a_result_then_idle_ends_the_turn_and_an_error_result_fails_it() {
    for (is_error, state, code) in [(false, "turn-ended", 0), (true, "turn-failed", 1)] {
        let fixture = Fixture::new();
        let all = [input(1), output(2), result(3, is_error)];
        let handle = fixture.dispatched(vec![
            step("running", &all[..1]),
            step("running", &all[..2]),
            step("running", &all),
            step("idle", &all),
        ]);
        let output = fixture.wait(&handle, &[]);
        assert_eq!(
            output.status.code(),
            Some(code),
            "{state}: {}",
            text(&output)
        );
        assert_eq!(fixture.afters(), vec![0, 1, 2, 3], "{state}");
        let status = fixture.status_json(&handle);
        assert_eq!(status["state"], state, "{status}");
        assert_eq!(status["settled_by"]["command"], "observe", "{status}");
        assert_eq!(status["watch"]["result"]["is_error"], is_error);
        assert_eq!(
            status["watch"]["event_counts"],
            json!({"input": 1, "output": 1, "result": 1})
        );
        let events = fixture.events(&handle);
        assert_eq!(terminal_kinds(&events), vec!["exited"], "{events:?}");
        let terminal = events
            .iter()
            .find(|event| event["kind"] == "exited")
            .unwrap();
        assert_eq!(terminal["data"]["status"], code);
        assert_eq!(
            events.last().unwrap()["data"]["consumer"],
            "collect",
            "wait records the collect acknowledgement"
        );
        assert_eq!(terminal["data"]["hosted_state"], state);
        assert_eq!(
            kinds(&events, "activity"),
            4,
            "an activity event per kept answer, the settling one included: {events:?}"
        );
    }
}

/// Claim: a follow-up input after a result and before the next result keeps
/// the run waiting even while the session reads idle; the turn ends at the
/// result that follows it. Rejects deciding on a result an input superseded.
#[test]
fn a_follow_up_input_after_a_result_keeps_the_run_waiting() {
    let fixture = Fixture::new();
    let first = [input(1), output(2), result(3, false)];
    let follow_up = [input(1), output(2), result(3, false), input(4)];
    let all = [
        input(1),
        output(2),
        result(3, false),
        input(4),
        output(5),
        result(6, false),
    ];
    let handle = fixture.dispatched(vec![
        step("running", &first),
        step("idle", &follow_up),
        step("running", &all[..5]),
        step("idle", &all),
    ]);
    let output = fixture.wait(&handle, &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output));
    assert_eq!(fixture.observe_calls().len(), 4, "the run ended early");
    let watch = &fixture.status_json(&handle)["watch"];
    assert_eq!(watch["input_seq"], 4);
    assert_eq!(watch["result_seq"], 6);
}

/// Claim: a session archived before any result makes the run archived and
/// wait exits 126 as executor-lost; a run whose turn ended stays turn-ended
/// when its session is archived later, and watching it again makes no call.
/// Rejects a final state that changes.
#[test]
fn archived_before_a_result_is_archived_and_a_final_state_never_changes() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![
        step("running", &[input(1)]),
        step("archived", &[input(1)]),
    ]);
    let output = fixture.wait(&handle, &[]);
    assert_eq!(output.status.code(), Some(126), "{}", text(&output));
    assert_eq!(fixture.status_json(&handle)["state"], "archived");
    assert_eq!(
        terminal_kinds(&fixture.events(&handle)),
        vec!["executor-lost"]
    );

    let fixture = Fixture::new();
    let all = [input(1), result(2, false)];
    let handle = fixture.dispatched(vec![step("idle", &all)]);
    assert_eq!(fixture.wait(&handle, &[]).status.code(), Some(0));
    let calls = fixture.observe_calls().len();
    fixture.observe(vec![step("archived", &all)]);
    for args in [
        vec!["wait", handle.as_str(), "--poll-seconds", "1"],
        vec!["follow", handle.as_str(), "--consumer", "fixture"],
        vec!["events", "--run", handle.as_str(), "--follow"],
    ] {
        let output = fixture.agent_delegate(&args);
        assert!(output.status.success(), "{args:?}: {}", text(&output));
    }
    assert_eq!(fixture.observe_calls().len(), calls, "a final run was read");
    assert_eq!(fixture.status_json(&handle)["state"], "turn-ended");
    assert_eq!(terminal_kinds(&fixture.events(&handle)), vec!["exited"]);
}

/// Claim: a session requiring action records that the run needs input once,
/// with one needs-input event, and keeps waiting until its turn ends.
/// Rejects ending the turn on requires_action, or an event per answer.
#[test]
fn requires_action_records_needs_input_once_and_keeps_waiting() {
    let fixture = Fixture::new();
    let all = [input(1), output(2), output(3), result(4, false)];
    let handle = fixture.dispatched(vec![step("requires_action", &all[..2])]);
    let output = fixture.wait(&handle, &["--timeout", "2"]);
    assert_eq!(output.status.code(), Some(124), "{}", text(&output));
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "dispatched");
    assert_eq!(status["watch"]["needs_input"], true, "{status}");
    let rendered =
        String::from_utf8_lossy(&fixture.agent_delegate(&["status", &handle]).stdout).into_owned();
    assert!(rendered.contains("needs input: yes"), "{rendered}");

    let before = fixture.observe_calls().len();
    fixture.observe(vec![
        step("requires_action", &all[..2]),
        step("requires_action", &all[..3]),
        step("running", &all[..3]),
        step("idle", &all),
    ]);
    let output = fixture.wait(&handle, &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output));
    assert_eq!(
        fixture.observe_calls().len(),
        before + 4,
        "the run ended early"
    );
    let events = fixture.events(&handle);
    assert_eq!(kinds(&events, "needs-input"), 1, "{events:?}");
    assert_eq!(fixture.status_json(&handle)["watch"]["needs_input"], false);
}

/// Claim: an answer reporting `complete: false` is followed at once by a
/// call at its cursor, and no final state is decided on an incomplete read:
/// the first page shows a result and idle, the rest shows a newer input.
/// Rejects ending the turn on the first page, or waiting a poll interval
/// before reading the rest.
#[test]
fn an_incomplete_read_is_continued_at_once_and_decides_nothing() {
    let fixture = Fixture::new();
    let early = [input(1), result(2, false), input(3)];
    let all = [input(1), result(2, false), input(3), result(4, false)];
    let paged = |events: &[Value]| json!({"status": "idle", "events": events, "page": 2});
    let handle = fixture.dispatched(vec![paged(&early), paged(&early), paged(&all)]);
    let output = fixture.agent_delegate(&["wait", &handle, "--poll-seconds", "3"]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output));
    assert_eq!(
        fixture.afters(),
        vec![0, 2, 3],
        "the read was not continued"
    );
    let calls = fixture.observe_calls();
    let gap = calls[1]["at"].as_f64().unwrap() - calls[0]["at"].as_f64().unwrap();
    assert!(gap < 2.0, "the rest of the read waited {gap}s");
    let poll = calls[2]["at"].as_f64().unwrap() - calls[1]["at"].as_f64().unwrap();
    assert!(
        poll >= 2.5,
        "the next read came after {poll}s, not the poll interval"
    );
    let watch = &fixture.status_json(&handle)["watch"];
    assert_eq!(watch["result_seq"], 4);
}

/// Claim: a document about another session, or one whose cursor is below
/// the recorded one, is recorded as unavailable with its reason and moves
/// nothing: no event is counted, no answer kept and no state reached.
/// Rejects trusting a foreign session's result or rewinding the cursor.
#[test]
fn a_stale_or_foreign_document_moves_nothing() {
    let fixture = Fixture::new();
    let foreign = json!({"raw": {"schema": "agent-remote-hosted-provider/1", "command": "session observe",
        "outcome": "observed", "session_id": "cse_other", "session": {"session_status": "idle"},
        "events": [{"seq": 2, "kind": "result", "result": {"is_error": false}}], "latest": {},
        "cursor": 2, "complete": true}});
    let stale = json!({"raw": {"schema": "agent-remote-hosted-provider/1", "command": "session observe",
        "outcome": "observed", "session_id": "cse_fixture01", "session": {"session_status": "idle"},
        "events": [], "latest": {}, "cursor": 0, "complete": true}});
    let handle = fixture.dispatched(vec![
        step("running", &[input(1)]),
        foreign,
        stale,
        step("running", &[input(1)]),
    ]);
    let output = fixture.wait(&handle, &["--timeout", "4"]);
    assert_eq!(output.status.code(), Some(124), "{}", text(&output));
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "dispatched", "{status}");
    let watch = &status["watch"];
    assert_eq!(watch["event_counts"], json!({"input": 1}), "{status}");
    assert_eq!(watch["cursor"], 1);
    assert_eq!(watch["unavailable"], 2);
    assert_eq!(watch["kept"], 1, "{status}");
    assert!(
        fixture.afters().iter().all(|after| *after <= 1),
        "{:?}",
        fixture.afters()
    );
    let kept: Vec<_> = fs::read_dir(fixture.run_dir(&handle))
        .unwrap()
        .filter_map(|entry| {
            let name = entry.unwrap().file_name().to_string_lossy().into_owned();
            name.starts_with("hosted-observe-").then_some(name)
        })
        .collect();
    assert_eq!(kept.len(), 2, "only the first answer is kept: {kept:?}");
}

/// Claim: one `quota` answer stops wait and follow at once with the
/// cannot-be-observed exit 69 naming the reason, and the run stays
/// dispatched. Rejects polling into an exhausted quota.
#[test]
fn a_quota_answer_stops_at_once_as_cannot_be_observed() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![unavailable("quota")]);
    let output = fixture.wait(&handle, &[]);
    assert_eq!(output.status.code(), Some(69), "{}", text(&output));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("cannot be observed: quota"),
        "{}",
        text(&output)
    );
    assert_eq!(fixture.observe_calls().len(), 1);
    let output = fixture.agent_delegate(&["follow", &handle, "--poll-seconds", "1"]);
    assert_eq!(output.status.code(), Some(69), "{}", text(&output));
    assert!(String::from_utf8_lossy(&output.stdout).contains("cannot be observed: quota"));
    assert_eq!(fixture.observe_calls().len(), 2);
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "dispatched");
    assert_eq!(status["watch"]["last_unavailable"]["reason"], "quota");
}

/// Claim: five unavailable answers in a row stop wait with exit 69, a call
/// that passes its bound counting as one; an unavailable answer between
/// observed ones does not stop it. Rejects a retry storm and a watcher that
/// gives up on scattered failures.
#[test]
fn five_unavailable_answers_in_a_row_stop_and_scattered_ones_do_not() {
    let fixture = Fixture::new();
    let mut steps = vec![json!({"sleep": 5, "status": "running", "events": []})];
    steps.extend((0..5).map(|_| unavailable("server-error")));
    let handle = fixture.dispatched(steps);
    let output = fixture.wait(&handle, &["--observe-timeout", "1"]);
    assert_eq!(output.status.code(), Some(69), "{}", text(&output));
    assert_eq!(fixture.observe_calls().len(), 5);
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("server-error"),
        "{}",
        text(&output)
    );
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "dispatched");
    assert_eq!(status["watch"]["unavailable"], 5);

    let fixture = Fixture::new();
    let all = [input(1), result(2, false)];
    let mut steps = vec![step("running", &all[..1])];
    steps.extend((0..4).map(|_| unavailable("server-error")));
    steps.push(step("running", &all[..1]));
    steps.push(unavailable("network"));
    steps.push(step("idle", &all));
    let handle = fixture.dispatched(steps);
    let output = fixture.wait(&handle, &[]);
    assert_eq!(output.status.code(), Some(0), "{}", text(&output));
    assert_eq!(fixture.observe_calls().len(), 8);
}

/// Claim: wait and follow on a refused or not-created run end at once with
/// 126 and invoke no adapter; on an uncertain run both refuse with the
/// cannot-be-observed exit and name reconcile. Rejects a row that never
/// ends, and watching a run with no session.
#[test]
fn launch_failures_end_at_once_and_an_uncertain_run_names_reconcile() {
    let fixture = Fixture::new();
    let refused = fixture.launch("refused");
    let uncertain = fixture.launch("garbage");
    let not_created = fixture.launch("garbage");
    let output = fixture.agent_delegate(&["reconcile", &not_created]);
    assert!(output.status.success(), "{}", text(&output));
    assert_eq!(fixture.status_json(&not_created)["state"], "not-created");
    fixture.observe(vec![step("idle", &[input(1), result(2, false)])]);
    for handle in [&refused, &not_created] {
        for args in [
            vec!["wait", handle.as_str()],
            vec!["follow", handle.as_str(), "--consumer", "fixture"],
        ] {
            let started = Instant::now();
            let output = fixture.agent_delegate(&args);
            assert_eq!(
                output.status.code(),
                Some(126),
                "{args:?}: {}",
                text(&output)
            );
            assert!(started.elapsed() < Duration::from_secs(10));
        }
        assert_eq!(
            terminal_kinds(&fixture.events(handle)),
            vec!["launch-failed"]
        );
    }
    for args in [
        vec!["wait", uncertain.as_str()],
        vec!["follow", uncertain.as_str(), "--consumer", "fixture"],
    ] {
        let output = fixture.agent_delegate(&args);
        assert_eq!(
            output.status.code(),
            Some(69),
            "{args:?}: {}",
            text(&output)
        );
        let shown = format!(
            "{}{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            shown.contains(&format!("agent-delegate reconcile {uncertain}")),
            "{args:?}: {}",
            text(&output)
        );
    }
    assert!(fixture.observe_calls().is_empty(), "an adapter observed");
    assert_eq!(fixture.status_json(&uncertain)["state"], "uncertain");
}

/// Claim: `events --run` prints a hosted run's events with exactly one
/// terminal kind however many watchers saw its final state, and
/// `--follow` polls until it. Rejects a run with no terminal event or a
/// second one.
#[test]
fn events_print_exactly_one_terminal_kind() {
    let fixture = Fixture::new();
    let all = [input(1), output(2), result(3, false)];
    let handle = fixture.dispatched(vec![step("running", &all[..2]), step("idle", &all)]);
    let output = fixture.bounded(
        &[
            "events",
            "--run",
            &handle,
            "--follow",
            "--poll-seconds",
            "1",
        ],
        Duration::from_secs(30),
    );
    assert!(output.status.success(), "{}", text(&output));
    let printed: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(printed[0]["kind"], "dispatched");
    assert_eq!(printed[0]["data"]["execution"], "hosted");
    assert_eq!(terminal_kinds(&printed), vec!["exited"], "{printed:?}");
    for args in [
        vec!["wait", handle.as_str()],
        vec!["follow", handle.as_str(), "--consumer", "fixture"],
        vec!["events", "--run", handle.as_str()],
    ] {
        assert!(fixture.agent_delegate(&args).status.success(), "{args:?}");
    }
    let events = fixture.events(&handle);
    assert_eq!(terminal_kinds(&events), vec!["exited"], "{events:?}");
    let activity = events
        .iter()
        .find(|event| event["kind"] == "activity")
        .unwrap();
    assert_eq!(activity["data"]["type"], "hosted-observation");
    assert_eq!(activity["data"]["cursor"], 2);
    assert_eq!(activity["data"]["counts"], json!({"input": 1, "output": 1}));
}

/// Claim: two waits on one run at once record each provider event once,
/// keep one answer per change, end at the same final state and leave one
/// terminal event. Rejects double counting and a lost state change.
#[test]
fn two_concurrent_waits_record_each_event_once() {
    let fixture = Fixture::new();
    let all = [input(1), output(2), output(3), result(4, false)];
    let slow =
        |status: &str, events: &[Value]| json!({"status": status, "events": events, "sleep": 0.4});
    let handle = fixture.dispatched(vec![
        slow("running", &all[..2]),
        slow("running", &all[..2]),
        slow("running", &all[..3]),
        slow("running", &all[..3]),
        slow("idle", &all),
    ]);
    let spawn = || {
        fixture
            .command()
            .args(["wait", &handle, "--poll-seconds", "1"])
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
            .unwrap()
    };
    let (first, second) = (spawn(), spawn());
    for child in [first, second] {
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.code(), Some(0), "{}", text(&output));
    }
    assert!(
        fixture.afters().iter().filter(|after| **after == 0).count() >= 2,
        "the waits did not overlap: {:?}",
        fixture.afters()
    );
    let status = fixture.status_json(&handle);
    assert_eq!(status["state"], "turn-ended");
    assert_eq!(
        status["watch"]["event_counts"],
        json!({"input": 1, "output": 2, "result": 1}),
        "{status}"
    );
    let events = fixture.events(&handle);
    assert_eq!(terminal_kinds(&events), vec!["exited"]);
    let added: u64 = events
        .iter()
        .filter(|event| event["kind"] == "activity")
        .flat_map(|event| {
            event["data"]["added"]
                .as_object()
                .unwrap()
                .values()
                .cloned()
        })
        .map(|count| count.as_u64().unwrap())
        .sum();
    assert_eq!(added, 4, "{events:?}");
    let observations = status["observations"].as_array().unwrap();
    assert_eq!(
        observations
            .iter()
            .filter(|observation| observation["command"] == "observe")
            .count(),
        1
    );
}

/// Claim: cancel and steer, and the other commands that would act on a
/// hosted session, still refuse it, naming what is missing: steering and
/// cancelling a hosted session are not built. Rejects a refusal that still
/// blames event watching.
#[test]
fn cancel_and_steer_refuse_naming_steering_and_cancelling() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![step("running", &[input(1)])]);
    for args in [
        vec!["cancel", handle.as_str()],
        vec!["steer", handle.as_str(), "--message", "faster"],
        vec!["ack", "--consumer", "fixture", "--run", handle.as_str()],
        vec!["wait-any", "--run", handle.as_str(), "--timeout", "1"],
    ] {
        let output = fixture.agent_delegate(&args);
        assert!(!output.status.success(), "{args:?}: {}", text(&output));
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            stderr.contains("steering and cancelling a hosted session are not built")
                && !stderr.contains("missing slice"),
            "{args:?}: {}",
            text(&output)
        );
    }
    assert!(!fixture.run_dir(&handle).join("exit").exists());
    assert!(fixture.observe_calls().is_empty());
}

/// Claim: status, list, list --json and dash show the watched final states
/// and the last observation's age without calling the provider, and never
/// report completion, an exit or a process status. Rejects a turn-ended run
/// read as completed.
#[test]
fn status_and_list_show_watched_states_and_never_completion() {
    for (final_step, state) in [
        (step("idle", &[input(1), result(2, false)]), "turn-ended"),
        (step("idle", &[input(1), result(2, true)]), "turn-failed"),
        (step("archived", &[input(1)]), "archived"),
    ] {
        let fixture = Fixture::new();
        let handle = fixture.dispatched(vec![final_step]);
        fixture.wait(&handle, &[]);
        let calls = fixture.observe_calls().len();
        let views = [
            (
                vec!["status", handle.as_str()],
                format!("hosted state: {state}"),
            ),
            (
                vec!["status", handle.as_str(), "--json"],
                format!("\"state\":\"{state}\""),
            ),
            (vec!["list"], format!("state=hosted:{state}")),
            (vec!["list"], "observed_age=".to_owned()),
            (
                vec!["list", "--json"],
                format!("\"hosted_state\": \"{state}\""),
            ),
            (vec!["dash", "--once", "--all"], state.to_owned()),
        ];
        for (args, expected) in views {
            let output = fixture.agent_delegate(&args);
            assert!(output.status.success(), "{args:?}: {}", text(&output));
            let view = String::from_utf8_lossy(&output.stdout);
            assert!(
                view.contains(&expected),
                "{args:?} lacks {expected:?}:\n{view}"
            );
            assert_never_claims_completion(&view, &format!("{state} {args:?}"));
        }
        let status = fixture.status_json(&handle);
        assert!(status["last_observed_age_secs"].is_u64(), "{status}");
        assert!(status["watch"]["observed_age_secs"].is_u64(), "{status}");
        assert_eq!(
            fixture.observe_calls().len(),
            calls,
            "a view called the provider"
        );
    }
}

/// Claim: attach names a dispatched hosted run, and one that reached a final
/// state since the consumer's first attach, with a follow argv, and leaves
/// out an uncertain run, whose follow would refuse, and a final run the
/// consumer acknowledged. Rejects a delegated row that never ends.
#[test]
fn attach_names_hosted_runs_whose_follow_ends() {
    let fixture = Fixture::new();
    let attach = || {
        let output = fixture.agent_delegate(&[
            "attach",
            "--caller-session",
            CALLER,
            "--consumer",
            "fixture",
        ]);
        assert!(output.status.success(), "{}", text(&output));
        String::from_utf8_lossy(&output.stdout)
            .lines()
            .map(|line| serde_json::from_str::<Value>(line).unwrap())
            .collect::<Vec<_>>()
    };
    assert!(attach().is_empty());
    let dispatched = fixture.launch("created");
    let refused = fixture.launch("refused");
    let uncertain = fixture.launch("garbage");
    let named: Vec<String> = attach()
        .iter()
        .map(|row| {
            assert_eq!(
                row["argv"],
                json!([
                    "agent-delegate",
                    "follow",
                    row["handle"],
                    "--consumer",
                    "fixture"
                ])
            );
            row["handle"].as_str().unwrap().to_owned()
        })
        .collect();
    assert!(named.contains(&dispatched), "{named:?}");
    assert!(named.contains(&refused), "{named:?}");
    assert!(!named.contains(&uncertain), "{named:?}");
    let output = fixture.agent_delegate(&["follow", &refused, "--consumer", "fixture"]);
    assert_eq!(output.status.code(), Some(126), "{}", text(&output));
    let named: Vec<Value> = attach();
    assert!(
        !named.iter().any(|row| row["handle"] == refused.as_str()),
        "{named:?}"
    );
}

/// Claim: --poll-seconds takes a positive integer. Rejects a zero interval
/// that would poll without pause.
#[test]
fn poll_seconds_takes_a_positive_integer() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![step("running", &[input(1)])]);
    for value in ["0", "-1", "soon"] {
        let output =
            fixture.agent_delegate(&["wait", &handle, "--timeout", "1", "--poll-seconds", value]);
        assert_eq!(output.status.code(), Some(2), "{value}: {}", text(&output));
    }
    assert!(fixture.observe_calls().is_empty());
}

/// Claim: a watcher that finds a run final whose log lacks its terminal
/// event, as when the watcher that settled it stopped before writing it,
/// appends that event once and ends. Rejects an events --follow that polls a
/// final run forever.
#[test]
fn a_watcher_appends_a_terminal_event_its_settling_watcher_left_out() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![step("running", &[input(1)])]);
    let mut child = fixture
        .command()
        .args([
            "events",
            "--run",
            &handle,
            "--follow",
            "--poll-seconds",
            "1",
        ])
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(20);
    while fixture.observe_calls().is_empty() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    // A settling watcher's record write without its terminal event append,
    // under the metadata lock every record writer holds.
    let meta_path = fixture.run_dir(&handle).join("meta.json");
    let meta_lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(fixture.run_dir(&handle).join(".meta.lock"))
        .unwrap();
    assert_eq!(
        unsafe { libc::flock(meta_lock.as_raw_fd(), libc::LOCK_EX) },
        0
    );
    let mut meta: Value = serde_json::from_slice(&fs::read(&meta_path).unwrap()).unwrap();
    meta["hosted"]["state"] = json!("turn-ended");
    let staged = meta_path.with_file_name(".meta.json.fixture");
    fs::write(&staged, serde_json::to_vec_pretty(&meta).unwrap()).unwrap();
    fs::rename(&staged, &meta_path).unwrap();
    drop(meta_lock);
    while child.try_wait().unwrap().is_none() && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
    }
    if child.try_wait().unwrap().is_none() {
        child.kill().unwrap();
        panic!("events --follow kept polling a final run");
    }
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success(), "{}", text(&output));
    let printed: Vec<Value> = String::from_utf8_lossy(&output.stdout)
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(terminal_kinds(&printed), vec!["exited"], "{printed:?}");
    assert_eq!(terminal_kinds(&fixture.events(&handle)), vec!["exited"]);
}

/// Claim: each observe call is `session observe --session-id ID --after
/// CURSOR` from an argv with stdin closed, its cursor the recorded one.
/// Rejects a shell string, an inherited stdin or a cursor not from the
/// record.
#[test]
fn observe_runs_from_an_argv_with_the_recorded_cursor() {
    let fixture = Fixture::new();
    let all = [input(1), output(2), result(3, false)];
    let handle = fixture.dispatched(vec![step("running", &all[..2])]);
    fixture.wait(&handle, &["--timeout", "1"]);
    fixture.observe(vec![step("idle", &all)]);
    assert_eq!(fixture.wait(&handle, &[]).status.code(), Some(0));
    let calls = fixture.observe_calls();
    let last = calls.last().unwrap();
    assert_eq!(
        last["args"],
        json!([
            "session",
            "observe",
            "--session-id",
            SESSION,
            "--after",
            "2"
        ])
    );
    assert!(calls.iter().all(|call| call["stdin"] == ""));
}

/// `events --pending --consumer CONSUMER --run HANDLE` with `extra` flags.
fn pending(fixture: &Fixture, handle: &str, consumer: &str, extra: &[&str]) -> Output {
    let mut args = vec![
        "events",
        "--pending",
        "--consumer",
        consumer,
        "--run",
        handle,
    ];
    args.extend_from_slice(extra);
    let output = fixture.agent_delegate(&args);
    assert!(output.status.success(), "{}", text(&output));
    output
}

fn answer(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).unwrap()
}

/// Claim: `events --pending --run` reads a finished hosted run's recorded
/// event log like a local run's: it prints the terminal event, `--ack`
/// acknowledges that consumer only, and a second read is empty. Rejects
/// refusing a hosted run, which leaves its lead never prompted.
#[test]
fn pending_reads_and_acknowledges_a_hosted_run() {
    let fixture = Fixture::new();
    let all = [input(1), output(2), result(3, false)];
    let handle = fixture.dispatched(vec![step("idle", &all)]);
    assert!(fixture.wait(&handle, &[]).status.success());
    let observed = fixture.observe_calls().len();

    let printed = pending(&fixture, &handle, "lead", &[]);
    let terminal = answer(&printed);
    assert_eq!(terminal["kind"], "exited", "{}", text(&printed));
    assert_eq!(terminal["data"]["hosted_state"], "turn-ended");
    let acked = pending(&fixture, &handle, "lead", &["--ack"]);
    assert_eq!(answer(&acked), terminal);
    assert!(pending(&fixture, &handle, "lead", &[]).stdout.is_empty());
    assert_eq!(
        answer(&pending(&fixture, &handle, "other", &[])),
        terminal,
        "another consumer stays pending"
    );
    let json = answer(&pending(&fixture, &handle, "lead", &["--json"]));
    assert_eq!(json["state"], "acknowledged", "{json}");
    assert_eq!(fixture.observe_calls().len(), observed, "a provider call");
}

/// Claim: a hosted run whose terminal event is not recorded is not pending,
/// `--json` names it no-terminal, or no-log before it has a log, and the
/// read calls no provider. Rejects observing the provider session from a
/// delivery check.
#[test]
fn a_hosted_run_without_a_recorded_terminal_is_not_pending() {
    let fixture = Fixture::new();
    let handle = fixture.dispatched(vec![step("running", &[input(1)])]);
    let unlogged = answer(&pending(&fixture, &handle, "lead", &["--json"]));
    let events = fixture.run_dir(&handle).join("events.jsonl");
    assert!(!events.exists(), "an unwatched run has no log");
    assert_eq!(unlogged["state"], "no-log", "{unlogged}");
    let output = fixture.wait(&handle, &["--timeout", "2"]);
    assert_eq!(output.status.code(), Some(124), "{}", text(&output));
    assert!(events.exists());
    fixture.observe(vec![unavailable("pending-must-not-observe")]);
    let observed = fixture.observe_calls().len();

    assert!(pending(&fixture, &handle, "lead", &[]).stdout.is_empty());
    assert!(pending(&fixture, &handle, "lead", &["--ack"])
        .stdout
        .is_empty());
    let json = answer(&pending(&fixture, &handle, "lead", &["--json", "--ack"]));
    assert_eq!(json["state"], "no-terminal", "{json}");
    assert_eq!(json["run"], handle.as_str());
    assert_eq!(fixture.observe_calls().len(), observed, "a provider call");
    assert_eq!(fixture.status_json(&handle)["state"], "dispatched");
}
