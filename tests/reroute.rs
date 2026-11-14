//! `reroute`: changing the route of a live run.
//!
//! Each test starts real runs of fake backends through the built binary,
//! with a fake `agent-routing` that resolves the `implement` profile's
//! variants of an invented model, and a fake `arc` that logs its calls. The
//! fake Claude reads stream-json input and answers control requests; the
//! fake Codex is an `exec` run with no live channel, which a reroute
//! interrupts and resumes.

#[path = "common/executable.rs"]
mod executable;
#[allow(dead_code)]
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::RunStore;
use serde_json::Value;
use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

/// Resolves `implement` and its variants: none is the profile's own route,
/// `high` and `medium` other efforts, `other-model` another model of the
/// same provider, `other-provider` a route another provider pays for, and
/// `prohibited` a tier routing refuses. `validate` refuses the model
/// `banned-model` and accepts any other tuple.
const ROUTING: &str = r#"#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
with open(os.path.join(os.environ['FAKE_DIR'], 'routing.jsonl'), 'a') as f:
    f.write(json.dumps(args) + '\n')
def opt(name):
    return args[args.index(name) + 1] if name in args else None
if args[0] == 'resolve':
    profile = args[1].split(':')[0]
    variant = opt('--variant') or (args[1].split(':')[1] if ':' in args[1] else None)
    if variant == 'prohibited':
        sys.stderr.write('agent-routing: invented-model#max is a prohibited tier\n')
        sys.exit(2)
    table = {None: ('invented-model', 'low', 'fixture'),
             'high': ('invented-model', 'high', 'fixture'),
             'medium': ('invented-model', 'medium', 'fixture'),
             'other-model': ('invented-model-b', 'high', 'fixture'),
             'other-provider': ('invented-model', 'high', 'elsewhere')}
    model, effort, provider = table[variant]
    print(json.dumps({'backend': opt('--backend'), 'effort': effort, 'model': model,
                      'profile': profile + ':' + (variant or 'default'), 'provider': provider,
                      'route_version': 'fixture', 'stability': 'stable'}))
elif args[0] == 'validate':
    if opt('--model') == 'banned-model':
        sys.stderr.write('agent-routing: banned-model is banned\n')
        sys.exit(2)
    print(json.dumps({'backend': opt('--backend'), 'backend_model': opt('--model'),
                      'base_profile': opt('--profile'), 'canonical_model': opt('--model'),
                      'effort': opt('--effort'), 'provider': opt('--provider'),
                      'reason': opt('--reason'), 'route_version': 'fixture',
                      'stability': 'stable', 'selection_kind': 'operator-directed'}))
else:
    sys.exit(64)
"#;

/// A stream-json Claude that answers control requests with success, or with
/// an error while `refuse-control` exists, logs its launches and input, and
/// ends when `gate` exists.
const CLAUDE: &str = r#"#!/usr/bin/env python3
import json, os, sys, threading, time
d = os.environ['FAKE_DIR']
args = sys.argv[1:]
def log(name, value):
    with open(os.path.join(d, name), 'a') as f:
        f.write(json.dumps(value) + '\n')
log('launches.jsonl', {'backend': 'claude', 'argv': args, 'pid': os.getpid()})
sid = args[args.index('--resume') + 1] if '--resume' in args else '00000000-0000-4000-8000-0000000000c1'
log('input.jsonl', json.loads(sys.stdin.readline()))
print(json.dumps({'type': 'system', 'subtype': 'init', 'session_id': sid}), flush=True)
def serve():
    for line in sys.stdin:
        record = json.loads(line)
        log('input.jsonl', record)
        if record.get('type') == 'control_request':
            if os.path.exists(os.path.join(d, 'refuse-control')):
                answer = {'subtype': 'error', 'request_id': record['request_id'], 'error': 'the fixture refuses'}
            else:
                answer = {'subtype': 'success', 'request_id': record['request_id'], 'response': {}}
            print(json.dumps({'type': 'control_response', 'response': answer}), flush=True)
threading.Thread(target=serve, daemon=True).start()
while not os.path.exists(os.path.join(d, 'gate')):
    time.sleep(0.02)
print(json.dumps({'type': 'result', 'session_id': sid, 'result': 'done'}), flush=True)
"#;

/// A Codex `exec`: it logs its launch and prompt, names its session, and
/// ends when `gate` exists, or `gate-resume` for a resume, which exits with
/// the status `resume-status` holds when it exists. While `slow-term` exists
/// it ends two seconds after SIGTERM rather than at once. As `codex queue` it
/// logs the call to `queue.jsonl` and accepts it.
const CODEX: &str = r#"#!/usr/bin/env python3
import json, os, signal, sys, time
d = os.environ['FAKE_DIR']
args = sys.argv[1:]
if args and args[0] == 'queue':
    with open(os.path.join(d, 'queue.jsonl'), 'a') as f:
        f.write(json.dumps(args) + '\n')
    if '--help' in args:
        print('Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>')
    else:
        print('queued message id=fixture')
    sys.exit(0)
resumed = 'resume' in args
prompt = sys.stdin.read()
with open(os.path.join(d, 'launches.jsonl'), 'a') as f:
    f.write(json.dumps({'backend': 'codex', 'argv': args, 'pid': os.getpid(), 'prompt': prompt}) + '\n')
sid = args[args.index('resume') + 1] if resumed else '00000000-0000-4000-8000-0000000000c2'
print('session id: ' + sid, flush=True)
print('resumed run' if resumed else 'first run', flush=True)
terminated = []
if os.path.exists(os.path.join(d, 'slow-term')):
    signal.signal(signal.SIGTERM, lambda *_: terminated.append(time.time()))
gate = os.path.join(d, 'gate-resume' if resumed else 'gate')
while not os.path.exists(gate):
    if terminated and time.time() - terminated[0] > 2:
        sys.exit(143)
    time.sleep(0.02)
if '-o' in args:
    with open(args[args.index('-o') + 1], 'w') as f:
        f.write('report')
status = os.path.join(d, 'resume-status')
if resumed and os.path.exists(status):
    sys.exit(int(open(status).read()))
"#;

/// An `arc` that logs each call and names a dispatch event.
const ARC: &str = r#"#!/bin/sh
printf '%s\n' "$*" >> "$FAKE_DIR/arc.log"
if [ "$2" = dispatch ]; then
  printf 'event: 01DISPATCH%s\n' "$(wc -l < "$FAKE_DIR/arc.log" | tr -d ' ')"
fi
exit 0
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
            "target/reroute-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = fs::remove_dir_all(&root);
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        for dir in [&bin, &state, &repo] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        executable::write_executable(&bin.join("agent-routing"), ROUTING);
        executable::write_executable(&bin.join("claude"), CLAUDE);
        executable::write_executable(&bin.join("codex"), CODEX);
        executable::write_executable(&bin.join("arc"), ARC);
        let brief = root.join("brief.md");
        fs::write(&brief, "the task").unwrap();
        Self {
            root,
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
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("HOME", &self.root)
            .env("CODEX_HOME", self.root.join(".codex"))
            .env("CLAUDE_CONFIG_DIR", self.root.join(".claude"))
            .env("FAKE_DIR", &self.root)
            .current_dir(&self.repo);
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "T3CODE_THREAD_ID",
            "ARC_SESSION",
        ] {
            command.env_remove(name);
        }
        command
    }

    /// Start a run of the `implement` profile on `backend`, answering its
    /// handle.
    fn run(&self, backend: &str, flags: &[&str]) -> String {
        let output = self
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                backend,
                "--repo",
            ])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(flags)
            .output()
            .unwrap();
        assert!(output.status.success(), "{}", text(&output.stderr));
        let handle = text(&output.stdout)
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        self.wait_for("the run's session", || {
            self.meta(&handle)["session_id"].is_string()
                || fs::read_to_string(self.run_dir(&handle).join("log"))
                    .is_ok_and(|log| log.contains("session id: "))
        });
        handle
    }

    fn invoke(&self, args: &[&str]) -> Output {
        self.command().args(args).output().unwrap()
    }

    fn reroute(&self, handle: &str, args: &[&str]) -> Output {
        let mut all = vec!["reroute", handle];
        all.extend_from_slice(args);
        self.invoke(&all)
    }

    fn reroute_json(&self, handle: &str, args: &[&str]) -> Value {
        let mut all = args.to_vec();
        all.push("--json");
        let output = self.reroute(handle, &all);
        assert!(output.status.success(), "{}", text(&output.stderr));
        serde_json::from_slice(&output.stdout).unwrap()
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.store().paths(handle).unwrap().dir
    }

    fn meta(&self, handle: &str) -> Value {
        serde_json::from_slice(&fs::read(self.run_dir(handle).join("meta.json")).unwrap()).unwrap()
    }

    fn exit(&self, handle: &str) -> Option<Value> {
        fs::read(self.run_dir(handle).join("exit"))
            .ok()
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
    }

    fn record(&self, handle: &str) -> Value {
        fs::read(self.run_dir(handle).join("route.json"))
            .map(|bytes| serde_json::from_slice(&bytes).unwrap())
            .unwrap_or(Value::Null)
    }

    fn events(&self, handle: &str) -> Vec<Value> {
        fs::read_to_string(self.run_dir(handle).join("events.jsonl"))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn runs(&self) -> Vec<String> {
        let mut runs: Vec<String> = fs::read_dir(self.state.join("agent-delegate/runs"))
            .unwrap()
            .flatten()
            .filter(|entry| entry.path().join("meta.json").is_file())
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .collect();
        runs.sort();
        runs
    }

    fn lines(&self, name: &str) -> Vec<Value> {
        fs::read_to_string(self.root.join(name))
            .unwrap_or_default()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }

    fn arc_calls(&self) -> Vec<String> {
        fs::read_to_string(self.root.join("arc.log"))
            .unwrap_or_default()
            .lines()
            .map(str::to_owned)
            .collect()
    }

    fn open(&self, gate: &str) {
        fs::write(self.root.join(gate), "").unwrap();
    }

    fn status(&self, handle: &str) -> Value {
        let output = self.invoke(&["status", handle, "--json"]);
        assert!(output.status.success(), "{}", text(&output.stderr));
        serde_json::from_slice(&output.stdout).unwrap()
    }

    /// Start `args` in the background, capturing its output.
    fn spawn(&self, args: &[&str]) -> Child {
        self.command()
            .args(args)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    /// Start `wait HANDLE --json` in the background.
    fn spawn_wait(&self, handle: &str) -> Child {
        self.command()
            .args([
                "wait",
                handle,
                "--json",
                "--allow-watched-wait",
                "--reason",
                "test",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn wait_for(&self, what: &str, mut ready: impl FnMut() -> bool) {
        let limit = Duration::from_secs(20).mul_f64(run_wait::load_scale());
        let started = Instant::now();
        while !ready() {
            assert!(started.elapsed() < limit, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for gate in ["gate", "gate-resume"] {
            let _ = fs::write(self.root.join(gate), "");
        }
    }
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

fn is_alive(pid: u64) -> bool {
    Path::new(&format!("/proc/{pid}")).exists()
}

/// Wait up to `limit` for `child` to exit, answering its output.
fn finish(mut child: Child, limit: Duration) -> Option<Output> {
    let started = Instant::now();
    while started.elapsed() < limit {
        if child.try_wait().unwrap().is_some() {
            return Some(child.wait_with_output().unwrap());
        }
        thread::sleep(Duration::from_millis(20));
    }
    None
}

fn still_running(child: &mut Child) -> bool {
    child.try_wait().unwrap().is_none()
}

/// Claim: a route routing refuses (a prohibited tier), another backend and
/// another provider are each refused, and the run keeps its process, route
/// and record. Rejects a reroute that touches the run before its route is
/// known to be allowed, and one that lets a session continue under another
/// backend or provider.
#[test]
fn a_refused_route_leaves_the_run_untouched() {
    let fixture = Fixture::new();
    let handle = fixture.run("claude", &[]);
    let pid = fixture.meta(&handle)["child_pid"].as_u64().unwrap();
    for (args, refusal) in [
        (vec!["--variant", "prohibited"], "prohibited tier"),
        (
            vec!["--backend", "codex", "--variant", "high"],
            "keeps the backend",
        ),
        (vec!["--variant", "other-provider"], "keeps the provider"),
        (
            vec![
                "--model",
                "banned-model",
                "--effort",
                "high",
                "--provider",
                "fixture",
                "--reason",
                "test",
            ],
            "banned",
        ),
    ] {
        let output = fixture.reroute(&handle, &args);
        assert!(!output.status.success(), "{args:?} was accepted");
        assert!(
            text(&output.stderr).contains(refusal),
            "{args:?}: {}",
            text(&output.stderr)
        );
    }
    let meta = fixture.meta(&handle);
    assert_eq!(meta["route"]["effort"], "low");
    assert_eq!(meta["child_pid"].as_u64(), Some(pid));
    assert!(is_alive(pid));
    assert!(fixture.exit(&handle).is_none());
    assert!(fixture.record(&handle).is_null());
    assert_eq!(fixture.runs(), vec![handle.clone()]);
    assert!(
        !fixture
            .lines("input.jsonl")
            .iter()
            .any(|input| input["type"] == "control_request"),
        "a refused route reached the backend"
    );
}

/// Claim: a Claude stream-json run takes a new effort on its live session:
/// the backend gets one `apply_flag_settings` request, the run keeps its
/// handle and process, and the run records the route in force, the change
/// and a `route-changed` event. Rejects a live-capable run being restarted,
/// and a change applied without being recorded.
#[test]
fn a_live_claude_run_switches_on_its_session_and_keeps_its_process() {
    let fixture = Fixture::new();
    let handle = fixture.run("claude", &[]);
    let pid = fixture.meta(&handle)["child_pid"].as_u64().unwrap();
    let answer = fixture.reroute_json(&handle, &["--variant", "high"]);
    assert_eq!(answer["applied"], "live", "{answer}");
    assert_eq!(answer["run"], handle);
    assert_eq!(answer["to"]["effort"], "high");
    let controls: Vec<Value> = fixture
        .lines("input.jsonl")
        .into_iter()
        .filter(|input| input["type"] == "control_request")
        .collect();
    assert_eq!(controls.len(), 1, "{controls:?}");
    assert_eq!(controls[0]["request"]["subtype"], "apply_flag_settings");
    assert_eq!(
        controls[0]["request"]["settings"],
        serde_json::json!({"effortLevel": "high"})
    );
    let meta = fixture.meta(&handle);
    assert_eq!(meta["child_pid"].as_u64(), Some(pid));
    assert!(is_alive(pid));
    assert!(fixture.exit(&handle).is_none());
    assert_eq!(meta["route"]["effort"], "high");
    assert_eq!(fixture.runs(), vec![handle.clone()]);
    let record = fixture.record(&handle);
    assert_eq!(record["changes"].as_array().unwrap().len(), 1, "{record}");
    assert_eq!(record["changes"][0]["applied"], "live");
    assert_eq!(record["changes"][0]["from"]["effort"], "low");
    assert!(fixture
        .events(&handle)
        .iter()
        .any(|event| event["kind"] == "route-changed"));
    let status = fixture.status(&handle);
    assert_eq!(status["route"]["in_force"]["effort"], "high", "{status}");
    assert_eq!(status["route"]["changes"].as_array().unwrap().len(), 1);
}

/// Claim: a backend that refuses the live change leaves the run's recorded
/// route as it was and the command fails naming the refusal. Rejects
/// recording a route the backend never took.
#[test]
fn a_live_change_the_backend_refuses_is_not_recorded() {
    let fixture = Fixture::new();
    let handle = fixture.run("claude", &[]);
    fixture.open("refuse-control");
    let output = fixture.reroute(&handle, &["--variant", "high"]);
    assert!(!output.status.success());
    assert!(
        text(&output.stderr).contains("the fixture refuses"),
        "{}",
        text(&output.stderr)
    );
    assert_eq!(fixture.meta(&handle)["route"]["effort"], "low");
    assert!(fixture.record(&handle).is_null());
}

/// Claim: a run with no live channel is interrupted and exactly one new run
/// resumes the same backend session under the new route, inheriting the
/// repository, memory cap, sandbox, caller and consumer, with a brief saying
/// to continue; the old handle forwards; a `wait` started before the
/// reroute returns only when the new run ends, with its outcome; and status
/// on either handle shows the history. Rejects a reroute that starts a fresh
/// session, a second run, a waiter released by the interruption, and a
/// history visible on one handle only.
#[test]
fn a_run_without_a_live_channel_is_resumed_once_and_its_handle_forwards() {
    let fixture = Fixture::new();
    let old = fixture.run(
        "codex",
        &[
            "--no-steerable",
            "--memory-max",
            "2G",
            "--caller-harness",
            "claude",
            "--caller-session",
            "caller-1",
            "--consumer",
            "acp:session-1",
            "--no-watch",
        ],
    );
    let old_meta = fixture.meta(&old);
    let mut waiter = fixture.spawn_wait(&old);
    thread::sleep(Duration::from_millis(300));
    let answer = fixture.reroute_json(&old, &["--variant", "high", "--message", "and add a test"]);
    assert_eq!(answer["applied"], "resumed", "{answer}");
    let new = answer["run"].as_str().unwrap().to_owned();
    assert_ne!(new, old);

    let runs = fixture.runs();
    assert_eq!(runs.len(), 2, "{runs:?}");
    let launches = fixture.lines("launches.jsonl");
    assert_eq!(launches.len(), 2, "{launches:?}");
    let resume = &launches[1];
    let argv: Vec<&str> = resume["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    let recorded = fixture.meta(&old);
    let session = recorded["session_id"].as_str().unwrap();
    assert!(
        argv.windows(2).any(|pair| pair == ["resume", session]),
        "{argv:?}"
    );
    assert!(
        argv.contains(&"model_reasoning_effort=\"high\""),
        "{argv:?}"
    );
    let first: Vec<&str> = launches[0]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .map(|arg| arg.as_str().unwrap())
        .collect();
    let sandbox = |argv: &[&str]| {
        argv.windows(2)
            .find(|pair| pair[0] == "-s")
            .map(|pair| pair[1].to_owned())
    };
    assert_eq!(sandbox(&argv), sandbox(&first));
    let prompt = resume["prompt"].as_str().unwrap();
    assert!(prompt.contains("do not start it over"), "{prompt}");
    assert!(prompt.contains("and add a test"), "{prompt}");
    assert!(
        prompt.starts_with("tapes-parent: claude:caller-1"),
        "{prompt}"
    );

    let new_meta = fixture.meta(&new);
    assert_eq!(new_meta["repo"], old_meta["repo"]);
    assert_eq!(
        new_meta["memory"]["requested_bytes"],
        old_meta["memory"]["requested_bytes"]
    );
    assert_eq!(new_meta["caller"], old_meta["caller"]);
    assert_eq!(new_meta["consumer"], old_meta["consumer"]);
    assert_eq!(new_meta["route"]["effort"], "high");
    assert_eq!(fixture.exit(&old).unwrap()["kind"], "cancelled");
    assert_eq!(fixture.record(&old)["forwarded_to"], new);
    assert_eq!(fixture.record(&new)["forwarded_from"], old);

    thread::sleep(Duration::from_millis(500));
    assert!(
        still_running(&mut waiter),
        "the wait returned when the turn was interrupted"
    );
    for handle in [&old, &new] {
        let status = fixture.status(handle);
        assert_eq!(status["state"]["handle"], new.as_str(), "{status}");
        assert_eq!(status["route"]["in_force"]["effort"], "high");
        let changes = status["route"]["changes"].as_array().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["applied"], "resumed");
        assert_eq!(changes[0]["continued_by"], new.as_str());
    }

    fixture.open("gate-resume");
    let output = finish(waiter, Duration::from_secs(20)).expect("the wait never returned");
    assert_eq!(output.status.code(), Some(0), "{}", text(&output.stderr));
    let result: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(result["handle"], new.as_str(), "{result}");
    assert!(text(&output.stderr).contains("was rerouted"));
}

/// Claim: a second reroute through the first handle reroutes the run doing
/// the work, and the first handle then forwards through both, for wait,
/// status and cancel: a cancel through the first handle cancels the third
/// run. Rejects forwarding that stops after one hop, and a cancel that
/// reaches only the interrupted run.
#[test]
fn a_reroute_of_a_reroute_forwards_through_both_and_cancel_reaches_the_work() {
    let fixture = Fixture::new();
    let first = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let second = fixture.reroute_json(&first, &["--variant", "high"])["run"]
        .as_str()
        .unwrap()
        .to_owned();
    fixture.wait_for("the second run's session", || {
        fs::read_to_string(fixture.run_dir(&second).join("log"))
            .is_ok_and(|log| log.contains("session id: "))
    });
    let answer = fixture.reroute_json(&first, &["--variant", "medium"]);
    assert_eq!(answer["handle"], second.as_str(), "{answer}");
    let third = answer["run"].as_str().unwrap().to_owned();
    assert_eq!(fixture.runs().len(), 3);
    assert_eq!(fixture.exit(&second).unwrap()["kind"], "cancelled");

    let status = fixture.status(&first);
    assert_eq!(status["state"]["handle"], third.as_str());
    let changes = status["route"]["changes"].as_array().unwrap();
    assert_eq!(changes.len(), 2, "{status}");
    assert_eq!(changes[0]["to"]["effort"], "high");
    assert_eq!(changes[1]["to"]["effort"], "medium");

    fixture.wait_for("the third run's process", || {
        fixture.meta(&third)["child_pid"].is_u64()
    });
    let output = fixture.invoke(&["cancel", &first, "--json"]);
    assert!(output.status.success(), "{}", text(&output.stderr));
    let cancelled: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(cancelled["handle"], third.as_str(), "{cancelled}");
    fixture.wait_for("the third run's end", || fixture.exit(&third).is_some());
    assert_eq!(fixture.exit(&third).unwrap()["kind"], "cancelled");
}

/// Claim: an Arc-bound run's records follow its route: a resumed reroute
/// ends the old dispatch, and the new run's dispatch names the new route
/// and the `--on-behalf-of` coordinate rewritten to it, which the
/// continuation brief tells the executor to carry; a live reroute ends the
/// run's dispatch and dispatches and binds a new one under the new
/// coordinate. Rejects later commits being attributed to the old effort.
#[test]
fn an_arc_bound_run_records_the_new_coordinate_for_the_continuation() {
    let fixture = Fixture::new();
    let old = fixture.run(
        "codex",
        &[
            "--no-steerable",
            "--no-watch",
            "--arc",
            "--change",
            "change-1",
            "--on-behalf-of",
            "codex:invented-model#low",
        ],
    );
    let answer = fixture.reroute_json(&old, &["--variant", "high"]);
    assert_eq!(answer["applied"], "resumed");
    assert_eq!(answer["on_behalf_of"], "codex:invented-model#high");
    let new = answer["run"].as_str().unwrap();
    let calls = fixture.arc_calls();
    let old_dispatch = fixture.meta(&old)["arc"]["dispatch_event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let end = calls
        .iter()
        .position(|call| call.starts_with(&format!("run end {old_dispatch} ")))
        .unwrap_or_else(|| panic!("no end of {old_dispatch}: {calls:?}"));
    let dispatch = calls
        .iter()
        .position(|call| {
            call.starts_with("run dispatch --route invented-model#high via codex")
                && call.contains("--on-behalf-of codex:invented-model#high")
                && call.contains("--change change-1")
        })
        .unwrap_or_else(|| panic!("no dispatch of the new coordinate: {calls:?}"));
    assert!(end < dispatch, "{calls:?}");
    assert_eq!(
        fixture.meta(new)["arc"]["on_behalf_of"],
        "codex:invented-model#high"
    );
    let prompt = fixture.lines("launches.jsonl")[1]["prompt"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        prompt.contains("`Implemented-by: codex:invented-model#high`"),
        "{prompt}"
    );

    let live = fixture.run(
        "claude",
        &[
            "--no-watch",
            "--arc",
            "--change",
            "change-1",
            "--on-behalf-of",
            "claude:invented-model#low",
        ],
    );
    fixture.wait_for("the live run's binding", || {
        fixture.meta(&live)["arc"]["bound_session"].is_string()
    });
    let before = fixture.meta(&live)["arc"]["dispatch_event_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let answer = fixture.reroute_json(&live, &["--variant", "high"]);
    assert_eq!(answer["applied"], "live");
    let arc = fixture.meta(&live)["arc"].clone();
    assert_eq!(arc["on_behalf_of"], "claude:invented-model#high", "{arc}");
    let after = arc["dispatch_event_id"].as_str().unwrap();
    assert_ne!(after, before);
    let calls = fixture.arc_calls();
    assert!(calls
        .iter()
        .any(|call| call.starts_with(&format!("run end {before} --outcome stopped"))));
    assert!(calls
        .iter()
        .any(|call| call.starts_with(&format!("run bind {after} "))));
    let notice = fixture
        .lines("input.jsonl")
        .into_iter()
        .rfind(|input| input["type"] == "user")
        .unwrap();
    assert!(
        notice
            .to_string()
            .contains("Implemented-by: claude:invented-model#high"),
        "{notice}"
    );
}

/// Claim: an ended run, a run with a queued follow-up and a request for the
/// route the run already has are refused, each saying what to do instead.
/// Rejects rerouting work that is over or that another launch will resume.
#[test]
fn ended_runs_and_queued_follow_ups_are_refused_with_what_to_do() {
    let fixture = Fixture::new();
    let handle = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let output = fixture.reroute(&handle, &[]);
    assert!(
        text(&output.stderr).contains("already runs"),
        "{}",
        text(&output.stderr)
    );
    let follow_up = fixture.root.join("follow-up.md");
    fs::write(&follow_up, "then this").unwrap();
    let queued = fixture.invoke(&[
        "follow-up",
        &handle,
        "--brief",
        follow_up.to_str().unwrap(),
        "--json",
    ]);
    assert!(queued.status.success(), "{}", text(&queued.stderr));
    let output = fixture.reroute(&handle, &["--variant", "high"]);
    assert!(!output.status.success());
    assert!(
        text(&output.stderr).contains("has a follow-up queued"),
        "{}",
        text(&output.stderr)
    );
    assert!(fixture.exit(&handle).is_none());

    let other = Fixture::new();
    let ended = other.run("codex", &["--no-steerable", "--no-watch"]);
    other.open("gate");
    other.wait_for("the run's end", || other.exit(&ended).is_some());
    let output = other.reroute(&ended, &["--variant", "high"]);
    assert!(!output.status.success());
    assert!(
        text(&output.stderr).contains("has ended; resume its session"),
        "{}",
        text(&output.stderr)
    );
    let resumed = other.invoke(&[
        "resume",
        &ended,
        "--variant",
        "high",
        "--brief",
        other.brief.to_str().unwrap(),
        "--no-steerable",
        "--no-watch",
    ]);
    assert!(resumed.status.success(), "{}", text(&resumed.stderr));
    other.wait_for("the resume's launch", || {
        other.lines("launches.jsonl").len() == 2
    });
    let launches = other.lines("launches.jsonl");
    assert!(launches[1]["argv"]
        .as_array()
        .unwrap()
        .iter()
        .any(|arg| arg == "model_reasoning_effort=\"high\""));
}

/// Claim: `events --follow`, `log --follow` and `follow` started on a run
/// before it is rerouted carry on into the continuation, say so, and end
/// when the work ends. Rejects followers that stop at the interruption.
#[test]
fn followers_started_before_a_reroute_follow_the_continuation() {
    let fixture = Fixture::new();
    let old = fixture.run("codex", &["--no-steerable", "--no-watch"]);
    let events = fixture.spawn(&["events", "--run", &old, "--follow"]);
    let log = fixture.spawn(&["log", &old, "--follow"]);
    let follow = fixture.spawn(&["follow", &old, "--json"]);
    thread::sleep(Duration::from_millis(500));
    let new = fixture.reroute_json(&old, &["--variant", "high"])["run"]
        .as_str()
        .unwrap()
        .to_owned();
    let mut followers = [events, log, follow];
    thread::sleep(Duration::from_millis(1000));
    for follower in followers.iter_mut() {
        assert!(
            still_running(follower),
            "a follower ended at the interruption"
        );
    }
    fixture.open("gate-resume");
    let [events, log, follow] = followers;
    let events = finish(events, Duration::from_secs(30)).expect("events never ended");
    assert!(
        text(&events.stdout).contains(&format!("\"handle\":\"{new}\"")),
        "{}",
        text(&events.stdout)
    );
    assert!(text(&events.stderr).contains("was rerouted"));
    let log = finish(log, Duration::from_secs(30)).expect("log never ended");
    assert!(
        text(&log.stdout).contains("resumed run"),
        "{}",
        text(&log.stdout)
    );
    assert!(text(&log.stderr).contains("was rerouted"));
    let follow = finish(follow, Duration::from_secs(30)).expect("follow never ended");
    assert!(
        text(&follow.stdout).contains("\"kind\":\"forwarded\""),
        "{}",
        text(&follow.stdout)
    );
}
