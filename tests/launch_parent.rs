//! A run whose dispatch knows its caller hands the backend a prompt whose
//! first line is tapes' launch-parent marker naming that caller,
//! `tapes-parent: <harness>:<session-id>`, with the brief following it
//! unchanged. A run with no caller the marker can name hands the backend the
//! brief as written.
//!
//! The fake backends keep the bytes each launch received on stdin and its
//! argv, so every assertion reads what the backend was handed.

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

const BRIEF: &str = "Reply with one word.\nAnything longer is wrong.\n";

const CLAUDE_CALLER: &str = "30000000-0000-4000-8000-000000000001";
const OTHER_CLAUDE_CALLER: &str = "30000000-0000-4000-8000-000000000002";
const CODEX_CALLER: &str = "019f0000-0000-7000-8000-000000000001";
const CLAUDE_CHILD: &str = "40000000-0000-4000-8000-000000000001";
const CODEX_CHILD: &str = "019f0000-0000-7000-8000-0000000000c1";
const CODEX_DAEMON_THREAD: &str = "019f0000-0000-7000-8000-0000000000d1";

/// The variables each harness exports for the session a command runs in,
/// and the one T3 Code exports for the thread it runs in.
const CALLER_VARIABLES: [&str; 7] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
    "ANTIGRAVITY_CONVERSATION_ID",
    "T3CODE_THREAD_ID",
];

/// A T3 thread id in the shape T3 gives a delegated task's thread.
const T3_THREAD: &str = "thread:delegated-task:command%3Amcp%3Afixture%3Adelegate-task%3Aone";

const ROUTING: &str = r#"#!/bin/sh
set -eu
backend=codex profile=explore
while [ "$#" -gt 0 ]; do
  case "$1" in
    --backend) backend=$2; shift 2 ;;
    --profile) profile=$2; shift 2 ;;
    *) shift ;;
  esac
done
effort=low provider=fixture-provider
if [ "$backend" = opencode ]; then effort=default provider=opencode-go; fi
printf '{"backend":"%s","effort":"%s","model":"fixture-model","profile":"%s","provider":"%s","route_version":"fixture","stability":"stable"}\n' "$backend" "$effort" "$profile" "$provider"
"#;

/// A backend that keeps its stdin and argv under `$PROMPTS`, then answers as
/// its harness does, or stays silent under `FAKE_SILENT=1`.
fn backend_script(name: &str, answer: &str) -> String {
    format!(
        r#"#!/bin/sh
set -eu
if [ "${{1:-}}" = auth ]; then printf 'OpenCode Go\n'; exit 0; fi
stem="$PROMPTS/{name}-$(date +%s%N)-$$"
printf '%s\n' "$@" > "$stem.argv.tmp"
case " $* " in
  *" --input-format stream-json "*)
    if [ "${{FAKE_STREAM:-0}}" = 1 ]; then
      head -n 1 > "$stem.stdin.tmp"
    else
      python3 -c 'import json,sys; sys.stdout.write("".join(part["text"] for part in json.loads(sys.stdin.readline())["message"]["content"]))' > "$stem.stdin.tmp"
    fi ;;
  *" --mode rpc "*) python3 -c 'import json,sys; sys.stdout.write(json.loads(sys.stdin.readline())["message"])' > "$stem.stdin.tmp" ;;
  *) cat > "$stem.stdin.tmp" ;;
esac
mv "$stem.argv.tmp" "$stem.argv"
mv "$stem.stdin.tmp" "$stem.stdin"
[ "${{FAKE_SILENT:-0}}" = 1 ] || {answer}
exit 0
"#
    )
}

/// A shared Codex app-server reached through `codex app-server proxy`: it
/// keeps each request and completes the one turn it is asked for.
const CODEX_DAEMON: &str = r#"#!/usr/bin/env python3
import json, os, sys
thread_id = os.environ['DAEMON_THREAD']
def emit(value):
    print(json.dumps(value), flush=True)
for line in sys.stdin:
    request = json.loads(line)
    with open(os.path.join(os.environ['PROMPTS'], 'daemon-requests.jsonl'), 'a') as log:
        log.write(json.dumps(request) + '\n')
    method = request.get('method')
    if method == 'initialize':
        emit({'id': request['id'], 'result': {'userAgent': 'codex-fixture/1'}})
    elif method == 'thread/start':
        emit({'id': request['id'], 'result': {'thread': {'id': thread_id}}})
    elif method == 'turn/start':
        emit({'id': request['id'], 'result': {'turn': {'id': 'turn-1', 'status': 'inProgress'}}})
        emit({'method': 'turn/started', 'params': {'threadId': thread_id, 'turn': {'id': 'turn-1', 'status': 'inProgress'}}})
        emit({'method': 'item/completed', 'params': {'threadId': thread_id, 'turnId': 'turn-1', 'item': {'type': 'agentMessage', 'text': 'word'}}})
        emit({'method': 'turn/completed', 'params': {'threadId': thread_id, 'turn': {'id': 'turn-1', 'status': 'completed', 'items': []}}})
    elif method == 'thread/archive':
        emit({'id': request['id'], 'result': {}})
"#;

/// One launch as the backend received it.
#[derive(Debug)]
struct Received {
    argv: Vec<String>,
    stdin: String,
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
    prompts: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/launch-parent-tests-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        let prompts = root.join("prompts");
        for dir in [&bin, &state, &task, &prompts] {
            fs::create_dir_all(dir).unwrap();
        }
        // These fixtures exercise transport and caller state independently of systemd.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(
            &bin.join("claude"),
            backend_script(
                "claude",
                &format!(
                    r#"printf '%s\n' '{{"type":"system","subtype":"init","session_id":"{CLAUDE_CHILD}"}}' '{{"type":"result","result":"word"}}'"#
                ),
            ),
        );
        executable::write_executable(
            &bin.join("codex-exec"),
            backend_script("codex", &format!("printf 'session id: {CODEX_CHILD}\\n'")),
        );
        executable::write_executable(
            &bin.join("codex"),
            "#!/bin/sh\nif [ \"${1:-}\" = app-server ]; then exec codex-daemon \"$@\"; fi\nexec codex-exec \"$@\"\n",
        );
        executable::write_executable(&bin.join("codex-daemon"), CODEX_DAEMON);
        executable::write_executable(&bin.join("pi"), backend_script("pi", "printf 'word\\n'"));
        executable::write_executable(
            &bin.join("opencode2"),
            backend_script("opencode", "printf 'sessionID: ses_fixture\\n'"),
        );
        let config = root.join("config/agent-delegate");
        fs::create_dir_all(&config).unwrap();
        fs::write(config.join("config.json"), r#"{"memory_total":"64G"}"#).unwrap();
        let brief = root.join("brief.md");
        fs::write(&brief, BRIEF).unwrap();
        Self {
            root,
            bin,
            state,
            task,
            brief,
            prompts,
        }
    }

    /// A command that runs in no harness session unless the test names one.
    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_DATA_HOME", self.root.join("data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("PROMPTS", &self.prompts)
            .env("DAEMON_THREAD", CODEX_DAEMON_THREAD)
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        for variable in CALLER_VARIABLES {
            command.env_remove(variable);
        }
        command
    }

    fn run(&self, backend: &str) -> Command {
        let mut command = self.command();
        command
            .args([
                "run",
                "--profile",
                "explore",
                "--backend",
                backend,
                "--memory-max",
                "64M",
            ])
            .arg("--repo")
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief);
        if backend == "codex" {
            command.arg("--no-steerable");
        }
        command
    }

    fn launch(&self, command: &mut Command) -> String {
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "launch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        handle(&output)
    }

    /// The launches `backend` has received, oldest first, once there are
    /// `count` of them.
    fn received(&self, backend: &str, count: usize) -> Vec<Received> {
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            let mut stems: Vec<PathBuf> = fs::read_dir(&self.prompts)
                .unwrap()
                .map(|entry| entry.unwrap().path())
                .filter(|path| {
                    path.extension()
                        .is_some_and(|extension| extension == "stdin")
                        && path
                            .file_name()
                            .unwrap()
                            .to_string_lossy()
                            .starts_with(&format!("{backend}-"))
                })
                .map(|path| path.with_extension(""))
                .collect();
            if stems.len() >= count {
                stems.sort();
                return stems
                    .into_iter()
                    .map(|stem| Received {
                        argv: fs::read_to_string(stem.with_extension("argv"))
                            .unwrap()
                            .lines()
                            .map(str::to_owned)
                            .collect(),
                        stdin: fs::read_to_string(stem.with_extension("stdin")).unwrap(),
                    })
                    .collect();
            }
            assert!(
                Instant::now() < deadline,
                "{backend} received {} of {count} launches",
                stems.len()
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn meta(&self, handle: &str) -> serde_json::Value {
        let path = self
            .state
            .join("agent-delegate/runs")
            .join(handle)
            .join("meta.json");
        serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
    }

    fn events(&self, handle: &str) -> Vec<serde_json::Value> {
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

    /// The JSON line a command prints.
    fn json(&self, args: &[&str]) -> serde_json::Value {
        let output = self.command().args(args).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn wait_for_session(&self, handle: &str) {
        let deadline = Instant::now() + Duration::from_secs(20);
        while self.meta(handle)["session_id"].is_null() {
            assert!(
                Instant::now() < deadline,
                "{handle} never recorded a session"
            );
            thread::sleep(Duration::from_millis(20));
        }
    }

    fn wait(&self, handle: &str) {
        let output = self
            .command()
            .args(["wait", handle, "--timeout", "20"])
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn handle(output: &Output) -> String {
    String::from_utf8_lossy(&output.stdout)
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap_or_else(|| panic!("no handle in {output:?}"))
        .trim()
        .to_owned()
}

fn marked(harness: &str, session: &str, brief: &str) -> String {
    format!("tapes-parent: {harness}:{session}\n{brief}")
}

/// Claim: a Claude run dispatched with a known caller hands Claude a stdin
/// prompt that opens with the marker naming that caller, the brief following
/// it unchanged. Rejects a prompt that is the bare brief, or that carries the
/// marker anywhere but its first line.
#[test]
fn a_claude_run_prompt_opens_with_the_callers_marker() {
    let fixture = Fixture::new();
    fixture.launch(fixture.run("claude").args([
        "--caller-harness",
        "claude",
        "--caller-session",
        CLAUDE_CALLER,
    ]));
    let [received] = <[Received; 1]>::try_from(fixture.received("claude", 1)).unwrap();
    assert_eq!(received.stdin, marked("claude", CLAUDE_CALLER, BRIEF));
}

/// Claim: a Codex run started from inside a Codex session, which names
/// itself only through `CODEX_THREAD_ID`, hands Codex a stdin prompt that
/// opens with the marker naming that thread. Rejects a marker written only
/// for callers named by flag.
#[test]
fn a_codex_run_prompt_opens_with_the_marker_of_the_session_it_runs_in() {
    let fixture = Fixture::new();
    fixture.launch(fixture.run("codex").env("CODEX_THREAD_ID", CODEX_CALLER));
    let [received] = <[Received; 1]>::try_from(fixture.received("codex", 1)).unwrap();
    assert_eq!(received.argv.last().map(String::as_str), Some("-"));
    assert_eq!(received.stdin, marked("codex", CODEX_CALLER, BRIEF));
}

/// Claim: a Pi run dispatched with a known caller hands Pi a stdin prompt
/// that opens with the marker naming that caller. Rejects the bare brief.
#[test]
fn a_pi_run_prompt_opens_with_the_callers_marker() {
    let fixture = Fixture::new();
    fixture.launch(fixture.run("pi").args([
        "--caller-harness",
        "claude",
        "--caller-session",
        CLAUDE_CALLER,
    ]));
    let [received] = <[Received; 1]>::try_from(fixture.received("pi", 1)).unwrap();
    assert_eq!(received.stdin, marked("claude", CLAUDE_CALLER, BRIEF));
}

/// Claim: an OpenCode run hands `opencode2 run` its prompt on stdin, opening
/// with the caller's marker, and passes no message argument. `opencode2 run`
/// joins message arguments and wraps each one holding a space in quotes, so
/// a prompt passed as an argument is recorded opening with `"` and its
/// marker reads as absent. Rejects a prompt delivered as an argument.
#[test]
fn an_opencode_run_prompt_reaches_stdin_opening_with_the_callers_marker() {
    let fixture = Fixture::new();
    fixture.launch(fixture.run("opencode").args([
        "--caller-harness",
        "claude",
        "--caller-session",
        CLAUDE_CALLER,
    ]));
    let [received] = <[Received; 1]>::try_from(fixture.received("opencode", 1)).unwrap();
    assert_eq!(received.stdin, marked("claude", CLAUDE_CALLER, BRIEF));
    assert_eq!(received.argv.last().map(String::as_str), Some("--"));
    assert!(
        received
            .argv
            .iter()
            .all(|argument| !argument.contains("Reply with")),
        "the prompt reached argv: {:?}",
        received.argv
    );
}

/// Claim: a run whose dispatch knows no caller hands the backend the brief
/// exactly as written, on every backend: no harness session variable, two
/// sessions' variables at once (the caller is ambiguous and recorded as
/// none), and a named caller whose id the marker cannot carry. Rejects a
/// marker with an empty or guessed caller, and a malformed marker line.
#[test]
fn a_run_with_no_known_caller_writes_no_marker() {
    let fixture = Fixture::new();
    for backend in ["claude", "codex", "pi", "opencode"] {
        fixture.launch(&mut fixture.run(backend));
    }
    fixture.launch(
        fixture
            .run("claude")
            .env("CLAUDE_CODE_SESSION_ID", CLAUDE_CALLER)
            .env("CODEX_THREAD_ID", CODEX_CALLER),
    );
    fixture.launch(fixture.run("claude").args([
        "--caller-harness",
        "claude",
        "--caller-session",
        "not a session id",
    ]));
    fixture.launch(fixture.run("claude").args([
        "--caller-harness",
        "gemini",
        "--caller-session",
        CLAUDE_CALLER,
    ]));
    for (backend, count) in [("claude", 4), ("codex", 1), ("pi", 1), ("opencode", 1)] {
        for received in fixture.received(backend, count) {
            assert_eq!(received.stdin, BRIEF, "{backend}");
        }
    }
}

/// Claim: a run dispatched inside a T3 thread records that thread in its
/// metadata and its dispatch event, beside a harness caller or without one,
/// and its prompt's marker still names only the harness session. Rejects a
/// T3 thread that is dropped, folded into the harness caller, or written into
/// the launch-parent marker.
#[test]
fn a_run_inside_a_t3_thread_records_the_thread_beside_its_caller() {
    let fixture = Fixture::new();
    let with_caller = fixture.launch(
        fixture
            .run("claude")
            .env("CLAUDE_CODE_SESSION_ID", CLAUDE_CALLER)
            .env("T3CODE_THREAD_ID", T3_THREAD),
    );
    let [received] = <[Received; 1]>::try_from(fixture.received("claude", 1)).unwrap();
    assert_eq!(received.stdin, marked("claude", CLAUDE_CALLER, BRIEF));
    let meta = fixture.meta(&with_caller);
    assert_eq!(meta["t3_thread"], T3_THREAD);
    assert_eq!(meta["caller"]["harness"], "claude");
    assert_eq!(meta["caller"]["session"], CLAUDE_CALLER);

    let alone = fixture.launch(fixture.run("pi").env("T3CODE_THREAD_ID", T3_THREAD));
    let [received] = <[Received; 1]>::try_from(fixture.received("pi", 1)).unwrap();
    assert_eq!(received.stdin, BRIEF);
    let meta = fixture.meta(&alone);
    assert_eq!(meta["t3_thread"], T3_THREAD);
    assert!(meta["caller"].is_null(), "{meta}");
    let events = fs::read_to_string(
        fixture
            .state
            .join("agent-delegate/runs")
            .join(&alone)
            .join("events.jsonl"),
    )
    .unwrap();
    let dispatched: serde_json::Value = events
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|event| event["kind"] == "dispatched")
        .expect("a dispatched event");
    assert_eq!(dispatched["data"]["t3_thread"], T3_THREAD);
}

/// Claim: a run records who dispatched it and who is told when it ends
/// separately, and a consumer of record belongs only to the launch that
/// names it. `--consumer t3:THREAD` sets the consumer and the T3 thread
/// beside the origin caller the marker names; the dispatch event and status
/// show the consumer; no harness adapter of the origin session delivers the
/// run. A resume, fork, rerun or follow-up started without `--consumer` has
/// none, so its completion reaches the harness that started it, and one
/// started with it has the consumer it names. Rejects a consumer that
/// replaces the origin, leaves the origin's adapters delivering, or is
/// inherited by a continuation started from a shell.
#[test]
fn a_consumer_of_record_belongs_only_to_the_launch_that_names_it() {
    let fixture = Fixture::new();
    let consumer = serde_json::json!({"kind": "t3", "id": T3_THREAD});
    let named = format!("t3:{T3_THREAD}");
    let parent = fixture.launch(fixture.run("claude").args([
        "--caller-harness",
        "claude",
        "--caller-session",
        CLAUDE_CALLER,
        "--consumer",
        &named,
    ]));
    let [received] = <[Received; 1]>::try_from(fixture.received("claude", 1)).unwrap();
    assert_eq!(received.stdin, marked("claude", CLAUDE_CALLER, BRIEF));
    let meta = fixture.meta(&parent);
    assert_eq!(meta["caller"]["harness"], "claude", "{meta}");
    assert_eq!(meta["caller"]["session"], CLAUDE_CALLER);
    assert_eq!(meta["consumer"], consumer);
    assert_eq!(meta["t3_thread"], T3_THREAD);
    let dispatched = fixture
        .events(&parent)
        .into_iter()
        .find(|event| event["kind"] == "dispatched")
        .expect("a dispatched event");
    assert_eq!(dispatched["data"]["consumer"], consumer);
    let status = fixture.json(&["status", &parent, "--json"]);
    assert_eq!(status["signals"]["consumer"], consumer, "{status}");
    for selection in [
        vec![
            "attach",
            "--caller-session",
            CLAUDE_CALLER,
            "--consumer",
            "native-tasks",
        ],
        vec!["events", "--caller-session", CLAUDE_CALLER],
    ] {
        let output = fixture.command().args(&selection).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!stdout.contains(&parent), "{selection:?}: {stdout}");
    }
    fixture.wait_for_session(&parent);
    fixture.wait(&parent);

    let output = fixture
        .command()
        .env("CODEX_THREAD_ID", CODEX_CALLER)
        .args(["resume", &parent, "--brief"])
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains("completion goes to consumer"), "{stdout}");
    let resumed = handle(&output);
    let meta = fixture.meta(&resumed);
    assert_eq!(meta["caller"]["harness"], "codex", "{meta}");
    assert!(meta["consumer"].is_null(), "resume: {meta}");
    assert!(meta["t3_thread"].is_null(), "resume: {meta}");
    fixture.wait(&resumed);

    let named_resume = fixture.launch(
        fixture
            .command()
            .args(["resume", &parent, "--consumer", &named, "--brief"])
            .arg(&fixture.brief),
    );
    let meta = fixture.meta(&named_resume);
    assert_eq!(meta["consumer"], consumer, "named resume");
    assert_eq!(meta["t3_thread"], T3_THREAD);
    fixture.wait(&named_resume);

    let forked = fixture.launch(
        fixture
            .command()
            .args(["fork", &parent, "--brief"])
            .arg(&fixture.brief),
    );
    assert!(fixture.meta(&forked)["consumer"].is_null(), "fork");
    fixture.wait(&forked);

    let followed = fixture.json(&[
        "follow-up",
        &parent,
        "--brief",
        fixture.brief.to_str().unwrap(),
        "--json",
    ]);
    let next = followed["new_handle"]
        .as_str()
        .expect("an applied follow-up");
    assert!(fixture.meta(next)["consumer"].is_null(), "follow-up");
    fixture.wait(next);

    let silent = fixture.launch(
        fixture
            .run("claude")
            .args(["--consumer", &named, "--first-output-timeout", "0"])
            .env("FAKE_SILENT", "1"),
    );
    let rerun = fixture.launch(
        fixture
            .command()
            .args(["rerun", &silent])
            .env("FAKE_SILENT", "1"),
    );
    assert!(fixture.meta(&rerun)["consumer"].is_null(), "rerun");
    let named_rerun = fixture.launch(
        fixture
            .command()
            .args(["rerun", &silent, "--consumer", &named])
            .env("FAKE_SILENT", "1"),
    );
    assert_eq!(
        fixture.meta(&named_rerun)["consumer"],
        consumer,
        "named rerun"
    );
}

/// Claim: a consumer of record matches an adapter by kind and id. A run
/// whose caller is the Codex session S and whose consumer is the T3 thread
/// with the same id S is delivered by no Codex or caller-session adapter: no
/// dispatch watch is armed, `watch --notify S` refuses it, and `events`,
/// `attach` and `ack` selecting by S skip it, while a run whose consumer is
/// `codex:S` itself is still selected. An adapter naming its harness skips a
/// run another harness's session S dispatched. Rejects matching a consumer
/// by its id alone, which delivers the run to two parties.
#[test]
fn a_consumer_of_record_matches_its_kind_as_well_as_its_id() {
    let fixture = Fixture::new();
    let foreign = format!("t3:{CODEX_CALLER}");
    let own = format!("codex:{CODEX_CALLER}");
    let caller = [
        "--caller-harness",
        "codex",
        "--caller-session",
        CODEX_CALLER,
    ];
    let output = fixture
        .run("claude")
        .args(caller)
        .args(["--consumer", &foreign])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains(&format!("completion goes to consumer {foreign}")),
        "{stdout}"
    );
    let collided = handle(&output);
    let delivered =
        fixture.launch(
            fixture
                .run("claude")
                .args(caller)
                .args(["--consumer", &own, "--no-watch"]),
        );
    let refused = fixture
        .command()
        .args(["watch", &collided, "--notify", CODEX_CALLER])
        .output()
        .unwrap();
    assert!(!refused.status.success(), "{refused:?}");
    assert!(
        String::from_utf8_lossy(&refused.stderr).contains(&foreign),
        "{refused:?}"
    );
    for selection in [
        vec![
            "attach",
            "--caller-session",
            CODEX_CALLER,
            "--consumer",
            "native-tasks",
        ],
        vec!["events", "--caller-session", CODEX_CALLER],
        vec![
            "ack",
            "--consumer",
            "fixture",
            "--caller-session",
            CODEX_CALLER,
            "--json",
        ],
    ] {
        let output = fixture
            .command()
            .args(&selection)
            .env("CODEX_THREAD_ID", CODEX_CALLER)
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(!stdout.contains(&collided), "{selection:?}: {stdout}");
        if selection[0] == "events" {
            assert!(stdout.contains(&delivered), "{selection:?}: {stdout}");
        }
    }
    let output = fixture
        .command()
        .args([
            "attach",
            "--caller-harness",
            "claude",
            "--caller-session",
            CODEX_CALLER,
            "--consumer",
            "native-tasks",
        ])
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(!stdout.contains(&delivered), "a Claude adapter: {stdout}");
    fixture.wait(&collided);
    fixture.wait(&delivered);
}

/// Claim: an adapter that does not name its harness matches a consumer of
/// record by the harness of its own process, detected from its environment
/// as caller capture detects it. With caller and consumer `codex:S`,
/// `attach` and `events` selecting by S select the run only from a Codex
/// environment: not from a Claude or Pi session with the same id, nor from
/// an environment naming no harness or two. A run without a consumer of
/// record is selected as before. Rejects using the run's own recorded
/// harness in place of the adapter's.
#[test]
fn an_adapter_without_its_harness_matches_by_its_own_environment() {
    let fixture = Fixture::new();
    let own = format!("codex:{CODEX_CALLER}");
    let caller = [
        "--caller-harness",
        "codex",
        "--caller-session",
        CODEX_CALLER,
    ];
    let consumed =
        fixture.launch(
            fixture
                .run("claude")
                .args(caller)
                .args(["--consumer", &own, "--no-watch"]),
        );
    let plain = fixture.launch(fixture.run("claude").args(caller).arg("--no-watch"));
    let selected = |environment: &[(&str, &str)], selection: &[&str]| -> String {
        let output = fixture
            .command()
            .args(selection)
            .envs(environment.iter().copied())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        String::from_utf8_lossy(&output.stdout).into_owned()
    };
    let attach = [
        "attach",
        "--caller-session",
        CODEX_CALLER,
        "--consumer",
        "native-tasks",
    ];
    let events = ["events", "--caller-session", CODEX_CALLER];
    for (environment, expected) in [
        (vec![("CODEX_THREAD_ID", CODEX_CALLER)], true),
        (vec![("CLAUDE_CODE_SESSION_ID", CODEX_CALLER)], false),
        (vec![("PI_SESSION_ID", CODEX_CALLER)], false),
        (vec![], false),
        (
            vec![
                ("CODEX_THREAD_ID", CODEX_CALLER),
                ("CLAUDE_CODE_SESSION_ID", CODEX_CALLER),
            ],
            false,
        ),
    ] {
        for selection in [&attach[..], &events[..]] {
            let stdout = selected(&environment, selection);
            assert_eq!(
                stdout.contains(&consumed),
                expected,
                "{environment:?} {selection:?}: {stdout}"
            );
            assert!(
                stdout.contains(&plain),
                "{environment:?} {selection:?}: {stdout}"
            );
        }
    }
    fixture.wait(&consumed);
    fixture.wait(&plain);
}

/// Claim: a resume's prompt opens with the marker naming the session that
/// dispatched the resume, not the parent run's caller. Rejects a resumed turn
/// without a marker or one naming the earlier launcher.
#[test]
fn a_resumed_turn_names_the_session_that_dispatched_the_resume() {
    let fixture = Fixture::new();
    let parent = fixture.launch(fixture.run("claude").args([
        "--caller-harness",
        "claude",
        "--caller-session",
        CLAUDE_CALLER,
    ]));
    fixture.wait_for_session(&parent);
    fixture.wait(&parent);
    fixture.launch(
        fixture
            .command()
            .args(["resume", &parent, "--brief"])
            .arg(&fixture.brief)
            .args([
                "--caller-harness",
                "claude",
                "--caller-session",
                OTHER_CLAUDE_CALLER,
            ]),
    );
    let received = fixture.received("claude", 2);
    assert!(received[1].argv.contains(&"--resume".to_owned()));
    assert_eq!(
        received[1].stdin,
        marked("claude", OTHER_CLAUDE_CALLER, BRIEF)
    );
}

/// Claim: a fork of a raw session hands the backend a prompt opening with
/// the marker naming the session that dispatched the fork. Rejects a fork
/// launched without one.
#[test]
fn a_forked_turn_names_the_session_that_dispatched_the_fork() {
    let fixture = Fixture::new();
    fixture.launch(
        fixture
            .command()
            .args([
                "fork",
                "--no-steerable",
                CODEX_CHILD,
                "--backend",
                "codex",
                "--profile",
                "explore",
            ])
            .arg("--repo")
            .arg(&fixture.task)
            .arg("--brief")
            .arg(&fixture.brief)
            .env("CODEX_THREAD_ID", CODEX_CALLER),
    );
    let [received] = <[Received; 1]>::try_from(fixture.received("codex", 1)).unwrap();
    assert!(received.argv.contains(&"fork".to_owned()));
    assert_eq!(received.stdin, marked("codex", CODEX_CALLER, BRIEF));
}

/// Claim: a rerun hands the replacement backend the original brief opening
/// with exactly one marker, naming the session that dispatched the rerun,
/// and a rerun with no known caller hands it the bare brief. Rejects a
/// replacement prompt that keeps the original caller's marker, stacks a
/// second marker on it, or alters the brief.
#[test]
fn a_rerun_names_only_the_session_that_dispatched_the_rerun() {
    let fixture = Fixture::new();
    let silent_original = || {
        fixture.launch(
            fixture
                .run("claude")
                .args([
                    "--caller-harness",
                    "claude",
                    "--caller-session",
                    CLAUDE_CALLER,
                ])
                .args(["--first-output-timeout", "0"])
                .env("FAKE_SILENT", "1"),
        )
    };
    let named = silent_original();
    fixture.received("claude", 1);
    fixture.launch(
        fixture
            .command()
            .args(["rerun", &named])
            .args([
                "--caller-harness",
                "codex",
                "--caller-session",
                CODEX_CALLER,
            ])
            .env("FAKE_SILENT", "1"),
    );
    fixture.received("claude", 2);
    let unnamed = silent_original();
    fixture.received("claude", 3);
    fixture.launch(
        fixture
            .command()
            .args(["rerun", &unnamed])
            .env("FAKE_SILENT", "1"),
    );

    let received = fixture.received("claude", 4);
    for rerun in [&received[1], &received[3]] {
        assert!(rerun
            .argv
            .windows(2)
            .any(|pair| pair == ["--input-format", "stream-json"]));
    }
    for original in [&received[0], &received[2]] {
        assert_eq!(original.stdin, marked("claude", CLAUDE_CALLER, BRIEF));
    }
    assert_eq!(received[1].stdin, marked("codex", CODEX_CALLER, BRIEF));
    assert_eq!(received[3].stdin, BRIEF);
}

/// Claim: the stream protocols carry the marker too. A steerable Claude
/// run's first stream-json user message, and a shared-daemon Codex turn's
/// `turn/start` input sent through `codex app-server proxy`, both open with
/// the marker naming the caller. Rejects a marker written only to plain
/// stdin prompts.
#[test]
fn streamed_and_proxied_prompts_open_with_the_callers_marker() {
    let fixture = Fixture::new();
    fixture.launch(
        fixture
            .run("claude")
            .arg("--steerable")
            .args([
                "--caller-harness",
                "claude",
                "--caller-session",
                CLAUDE_CALLER,
            ])
            .env("FAKE_STREAM", "1"),
    );
    let [received] = <[Received; 1]>::try_from(fixture.received("claude", 1)).unwrap();
    let message: serde_json::Value = serde_json::from_str(received.stdin.trim_end()).unwrap();
    let text = message["message"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("no text in {message}"));
    assert_eq!(text, marked("claude", CLAUDE_CALLER, BRIEF));

    let proxied = fixture.launch(
        fixture
            .command()
            .args(["run", "--profile", "implement", "--backend", "codex"])
            .arg("--codex-daemon")
            .arg("--repo")
            .arg(&fixture.task)
            .arg("--brief")
            .arg(&fixture.brief)
            .env("CODEX_THREAD_ID", CODEX_CALLER),
    );
    fixture.wait(&proxied);
    let requests = fs::read_to_string(fixture.prompts.join("daemon-requests.jsonl")).unwrap();
    let turn: serde_json::Value = requests
        .lines()
        .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
        .find(|request| request["method"] == "turn/start")
        .unwrap_or_else(|| panic!("no turn/start in {requests}"));
    assert_eq!(
        turn["params"]["input"][0]["text"],
        marked("codex", CODEX_CALLER, BRIEF)
    );
}

/// Claim: an Antigravity caller (`ANTIGRAVITY_CONVERSATION_ID`) writes
/// `tapes-parent: antigravity:<id>` at the start of the delegated prompt.
#[test]
fn an_antigravity_caller_emits_its_launch_parent_marker() {
    let fixture = Fixture::new();
    let antigravity_caller = "a0000000-0000-4000-8000-000000000099";
    let handle = fixture.launch(
        fixture
            .run("pi")
            .env("ANTIGRAVITY_CONVERSATION_ID", antigravity_caller),
    );
    fixture.wait(&handle);
    let [received] = <[Received; 1]>::try_from(fixture.received("pi", 1)).unwrap();
    assert_eq!(
        received.stdin,
        marked("antigravity", antigravity_caller, BRIEF)
    );
}
