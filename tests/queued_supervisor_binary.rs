//! Delayed dispatch runs the binary that queued it. A queued computer-use
//! round's supervisor, the follow-up keeper and the `resume` it launches all
//! rewrite run records, so a different `agent-delegate` on PATH, such as an
//! older installed one, must never run as any of them and drop fields it does
//! not know.
//!
//! Each fixture's PATH names a decoy `agent-delegate` standing in for an older
//! build: it logs each invocation, removes `parent_handle` from the record it
//! rewrites, and otherwise hands over to the binary under test so the run
//! still finishes.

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

/// An older `agent-delegate`. As a supervisor it drops `parent_handle` from
/// the record before supervising; as `resume` it drops it from the record of
/// the run it launched once that run ends.
const DECOY: &str = r#"#!/usr/bin/env python3
import json, os, subprocess, sys, time
args = sys.argv[1:]
with open(os.environ['DECOY_CALLS'], 'a') as calls:
    calls.write(' '.join(args) + '\n')
binary = os.environ['BINARY_UNDER_TEST']
def strip(run_dir):
    path = os.path.join(run_dir, 'meta.json')
    with open(path) as file:
        meta = json.load(file)
    meta.pop('parent_handle', None)
    with open(path, 'w') as file:
        json.dump(meta, file)
if args[:2] == ['__supervise', '--run-dir']:
    strip(args[2])
if args[:1] == ['resume']:
    result = subprocess.run([binary] + args, stdout=subprocess.PIPE)
    sys.stdout.buffer.write(result.stdout)
    sys.stdout.flush()
    for line in result.stdout.decode().splitlines():
        if line.startswith('handle: '):
            run_dir = os.path.join(os.environ['XDG_STATE_HOME'], 'agent-delegate', 'runs', line[len('handle: '):])
            deadline = time.time() + 30
            while not os.path.exists(os.path.join(run_dir, 'exit')) and time.time() < deadline:
                time.sleep(0.02)
            strip(run_dir)
    sys.exit(result.returncode)
os.execv(binary, [binary] + args)
"#;

/// A `cu` that grants every reservation and reports the ones still open.
const CU: &str = r#"#!/usr/bin/env python3
import fcntl, json, os, sys
args = sys.argv[1:]
state = os.environ['FAKE_CU_STATE']
with open(state + '.lock', 'a') as lock:
    fcntl.flock(lock, fcntl.LOCK_EX)
    try:
        with open(state) as file:
            data = json.load(file)
    except FileNotFoundError:
        data = {'next': 1, 'drivers': []}
    def option(name):
        return args[args.index(name) + 1]
    if args[:2] == ['session', 'begin']:
        driver = {'id': 'fake-cu-%d' % data['next'], 'session': True, 'exclusive': True,
                  'agent_pid': int(option('--pid')), 'detail': option('--why')}
        data['next'] += 1
        data['drivers'].append(driver)
        print(json.dumps(driver))
    elif args[:2] == ['session', 'end']:
        session = option('--session')
        was_open = any(driver['id'] == session for driver in data['drivers'])
        data['drivers'] = [driver for driver in data['drivers'] if driver['id'] != session]
        print(json.dumps({'ended': session, 'was_open': was_open, 'remaining': len(data['drivers'])}))
    elif args[:1] == ['status']:
        print(json.dumps({'active': bool(data['drivers']), 'aborted': False, 'drivers': data['drivers']}))
    else:
        sys.stderr.write('unexpected fake cu command\n')
        sys.exit(2)
    with open(state, 'w') as file:
        json.dump(data, file)
"#;

/// A Pi worker that loops until cancelled, finishes, or fails, by mode.
const PI: &str = r#"#!/bin/sh
cat > /dev/null
case "${FAKE_WORKER_MODE:-loop}" in
  fast) printf 'completed fake round\n'; exit 0 ;;
  *) while :; do printf 'active fake output\n'; sleep 0.05; done ;;
esac
"#;

/// A Claude worker that holds its first turn open until the gate exists.
const CLAUDE: &str = r#"#!/usr/bin/env python3
import json, os, sys, time
sys.stdin.readline() if '--input-format' in sys.argv else sys.stdin.read()
session = '00000000-0000-4000-8000-000000000001'
print(json.dumps({'type': 'system', 'subtype': 'init', 'session_id': session}), flush=True)
while not os.path.exists(os.environ['FAKE_GATE']):
    time.sleep(0.02)
print(json.dumps({'type': 'result', 'session_id': session, 'result': 'done'}), flush=True)
"#;

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    gate: PathBuf,
    decoy_calls: PathBuf,
    handles: Vec<String>,
}

impl Fixture {
    fn new(route: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/queued-supervisor-binary-tests-{}-{}",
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
        executable::write_executable(
            &bin.join("agent-routing"),
            format!("#!/bin/sh\nprintf '%s\\n' '{route}'\n"),
        );
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(&bin.join("cu"), CU);
        executable::write_executable(&bin.join("pi"), PI);
        executable::write_executable(&bin.join("claude"), CLAUDE);
        executable::write_executable(&bin.join("agent-delegate"), DECOY);
        let brief = root.join("brief.md");
        fs::write(&brief, "queued supervisor binary fixture\n").unwrap();
        Self {
            gate: root.join("gate"),
            decoy_calls: root.join("decoy-calls"),
            root,
            bin,
            state,
            repo,
            brief,
            handles: Vec::new(),
        }
    }

    fn computer_use() -> Self {
        Self::new(
            r#"{"backend":"pi","effort":"low","model":"computer-use-fake","profile":"computer-use","provider":"local","route_version":"fixture","stability":"stable"}"#,
        )
    }

    fn extract() -> Self {
        Self::new(
            r#"{"backend":"claude","effort":"low","model":"fixture-model","profile":"extract","provider":"fixture","route_version":"fixture","stability":"stable"}"#,
        )
    }

    fn command(&self, worker_mode: &str) -> Command {
        self.command_with(Path::new(env!("CARGO_BIN_EXE_agent-delegate")), worker_mode)
    }

    fn command_with(&self, program: &Path, worker_mode: &str) -> Command {
        // Only system directories follow the fixture's, so no installed
        // backend, cu or agent-delegate stands in for a fixture executable.
        let mut path = OsString::from(&self.bin);
        path.push(":/usr/bin:/bin");
        let mut command = Command::new(program);
        command
            .env("PATH", path)
            .env("HOME", &self.root)
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.state.join("config"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("FAKE_WORKER_MODE", worker_mode)
            .env("FAKE_CU_STATE", self.state.join("cu.json"))
            .env("FAKE_GATE", &self.gate)
            .env("DECOY_CALLS", &self.decoy_calls)
            .env("BINARY_UNDER_TEST", env!("CARGO_BIN_EXE_agent-delegate"))
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
            "CU_SESSION",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn adopt(&mut self, output: Output) -> String {
        assert!(
            output.status.success(),
            "dispatch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let handle = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        self.handles.push(handle.clone());
        handle
    }

    /// A computer-use parent that holds the desktop until cancelled, and a
    /// round queued behind it.
    fn queue_behind_active_parent(&mut self, worker_mode: &str) -> (String, String) {
        let output = self
            .command("loop")
            .args(["run", "--profile", "computer-use", "--backend", "pi"])
            .arg("--allow-experimental")
            .arg("--repo")
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(["--round-timeout", "30", "--first-output-timeout", "5"])
            .output()
            .unwrap();
        let parent = self.adopt(output);
        let output = self
            .command(worker_mode)
            .args(["resume", &parent, "--brief"])
            .arg(&self.brief)
            .output()
            .unwrap();
        let child = self.adopt(output);
        assert!(
            self.exit(&child).is_none(),
            "queued round ran before its parent ended"
        );
        (parent, child)
    }

    /// A Claude run that stays active until the gate opens.
    fn launch_held_extract(&mut self) -> String {
        let output = self
            .command("ignored")
            .args(["run", "--profile", "extract", "--backend", "claude"])
            .arg("--repo")
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .output()
            .unwrap();
        self.adopt(output)
    }

    /// Queue follow-up `next` on an active run through `program`.
    fn queue_follow_up(&self, program: &Path, parent: &str) {
        let next = self.root.join("next.md");
        fs::write(&next, "queued follow-up").unwrap();
        let output = self
            .command_with(program, "ignored")
            .args(["follow-up", parent, "--brief"])
            .arg(&next)
            .args(["--command-id", "next", "--json"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "follow-up failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let accepted: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(accepted["outcome"], "accepted", "{accepted}");
    }

    /// The run follow-up `next` resumed, once it is applied.
    fn applied_follow_up(&mut self, parent: &str) -> String {
        let events = self.run_dir(parent).join("events.jsonl");
        let mut child = None;
        self.wait_for("the follow-up outcome", || {
            let text = fs::read_to_string(&events).unwrap_or_default();
            text.lines()
                .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
                .filter(|event| {
                    event["kind"] == "follow-up" && event["data"]["command_id"] == "next"
                })
                .any(|event| match event["data"]["outcome"].as_str() {
                    Some("applied") => {
                        child = event["data"]["new_handle"].as_str().map(str::to_owned);
                        true
                    }
                    Some("rejected") => panic!("follow-up rejected: {event}"),
                    _ => false,
                })
        });
        let child = child.expect("applied follow-up names its resumed run");
        self.handles.push(child.clone());
        child
    }

    fn control(&self, args: &[&str]) -> Output {
        let output = self.command("ignored").args(args).output().unwrap();
        assert!(
            output.status.success(),
            "{args:?} failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    fn wait(&self, handle: &str) -> Option<i32> {
        self.command("ignored")
            .args(["wait", handle, "--timeout", "30"])
            .output()
            .unwrap()
            .status
            .code()
    }

    fn run_dir(&self, handle: &str) -> PathBuf {
        self.state.join("agent-delegate/runs").join(handle)
    }

    fn meta(&self, handle: &str) -> serde_json::Value {
        serde_json::from_str(&fs::read_to_string(self.run_dir(handle).join("meta.json")).unwrap())
            .unwrap()
    }

    fn exit(&self, handle: &str) -> Option<serde_json::Value> {
        let text = fs::read_to_string(self.run_dir(handle).join("exit")).ok()?;
        serde_json::from_str(&text).ok()
    }

    fn decoy_calls(&self) -> String {
        fs::read_to_string(&self.decoy_calls).unwrap_or_default()
    }

    fn wait_for(&self, what: &str, mut condition: impl FnMut() -> bool) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while !condition() {
            assert!(Instant::now() < deadline, "timed out waiting for {what}");
            thread::sleep(Duration::from_millis(20));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        for handle in self.handles.iter().rev() {
            let _ = self.command("ignored").args(["cancel", handle]).output();
        }
        let _ = fs::write(&self.gate, "release");
        reap_processes_under(&self.root);
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn reap_processes_under(root: &Path) {
    let needle = format!("{}/", root.display());
    let Ok(entries) = fs::read_dir("/proc") else {
        return;
    };
    for entry in entries.flatten() {
        let Ok(pid) = entry.file_name().to_string_lossy().parse::<i32>() else {
            continue;
        };
        let Ok(cmdline) = fs::read(entry.path().join("cmdline")) else {
            continue;
        };
        if String::from_utf8_lossy(&cmdline).contains(needle.as_str()) {
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
}

/// Claim: a queued computer-use round is supervised by the binary that queued
/// it, so its record keeps the fields that binary wrote.
/// Rejects: a queued supervisor resolved through PATH, where another
/// `agent-delegate` supervises the round and drops `parent_handle`.
#[test]
fn queued_round_record_keeps_queuing_binary_fields_when_path_names_another_agent_delegate() {
    let mut fixture = Fixture::computer_use();
    let (parent, child) = fixture.queue_behind_active_parent("fast");
    assert_eq!(fixture.meta(&child)["parent_handle"], parent.as_str());

    fixture.control(&["cancel", &parent]);
    assert_eq!(fixture.wait(&child), Some(0));

    let exit = fixture.exit(&child).unwrap();
    assert_eq!(exit["kind"], "exited", "{exit}");
    assert_eq!(fixture.meta(&child)["parent_handle"], parent.as_str());
    assert_eq!(
        fixture.decoy_calls(),
        "",
        "the agent-delegate on PATH ran during queued dispatch"
    );
}

/// Claim: a queued round's supervisor is listed as agent-delegate.
/// Rejects: a supervisor started through /proc/<pid>/exe that keeps the
/// kernel's name for that path, "exe".
#[test]
fn queued_supervisor_is_named_agent_delegate() {
    let mut fixture = Fixture::computer_use();
    let (parent, child) = fixture.queue_behind_active_parent("loop");
    fixture.control(&["cancel", &parent]);
    fixture.wait_for("the queued round's backend", || {
        fixture.meta(&child)["lifecycle"]["process_group_id"].is_u64()
    });
    let supervisor = fixture.meta(&child)["supervisor_pid"].as_u64().unwrap();
    let name = fs::read_to_string(format!("/proc/{supervisor}/comm")).unwrap();
    assert_eq!(name.trim(), "agent-delegate");
    fixture.control(&["cancel", &child]);
    assert_eq!(fixture.wait(&child), Some(126));
}

/// Claim: a queued round whose supervisor refuses it ends launch-failed with
/// the refusal as its reason, and `wait` returns 126.
/// Rejects: a refused queued dispatch left pending or recorded as exited.
#[test]
fn queued_supervisor_refusal_records_launch_failed() {
    let mut fixture = Fixture::computer_use();
    let (parent, child) = fixture.queue_behind_active_parent("fast");
    fs::remove_file(fixture.bin.join("pi")).unwrap();
    fixture.control(&["cancel", &parent]);
    assert_eq!(fixture.wait(&child), Some(126));

    let exit = fixture.exit(&child).unwrap();
    assert_eq!(exit["kind"], "launch-failed", "{exit}");
    assert!(
        exit["reason"].as_str().unwrap().contains("failed-startup"),
        "{exit}"
    );
    let lifecycle = &fixture.meta(&child)["lifecycle"];
    assert_eq!(lifecycle["state"], "failed", "{lifecycle}");
    assert_eq!(lifecycle["termination_reason"], "failed-startup");
}

/// Claim: a follow-up queued on an active run is delivered by the binary that
/// accepted it: its keeper and the `resume` it launches never come from PATH,
/// and the resumed run's record keeps the fields that binary writes.
/// Rejects: a keeper or `resume` resolved through PATH, where another
/// `agent-delegate` writes the resumed record and drops `parent_handle`.
#[test]
fn queued_follow_up_resumes_with_accepting_binary_when_path_names_another_agent_delegate() {
    let mut fixture = Fixture::extract();
    let parent = fixture.launch_held_extract();
    fixture.queue_follow_up(Path::new(env!("CARGO_BIN_EXE_agent-delegate")), &parent);

    fs::write(&fixture.gate, "release").unwrap();
    let child = fixture.applied_follow_up(&parent);
    assert_eq!(fixture.wait(&child), Some(0));

    assert_eq!(fixture.meta(&child)["parent_handle"], parent.as_str());
    assert_eq!(
        fixture.decoy_calls(),
        "",
        "the agent-delegate on PATH ran during follow-up delivery"
    );
}

/// Claim: a follow-up queued before the accepting executable is reinstalled is
/// still delivered, by the accepting binary, and the reinstalled one never runs.
/// Rejects: delivery through the reinstalled path, and a resume that names its
/// own unlinked path for its supervisor and fails to launch.
#[test]
fn queued_follow_up_survives_reinstall_of_accepting_binary() {
    let mut fixture = Fixture::extract();
    let installed = fixture.root.join("installed/agent-delegate");
    fs::create_dir_all(installed.parent().unwrap()).unwrap();
    executable::write_executable(
        &installed,
        fs::read(env!("CARGO_BIN_EXE_agent-delegate")).unwrap(),
    );
    let parent = fixture.launch_held_extract();
    fixture.queue_follow_up(&installed, &parent);
    let marker = fixture.root.join("reinstalled-ran");
    fs::remove_file(&installed).unwrap();
    executable::write_executable(
        &installed,
        format!("#!/bin/sh\ntouch '{}'\nexit 1\n", marker.display()),
    );

    fs::write(&fixture.gate, "release").unwrap();
    let child = fixture.applied_follow_up(&parent);
    assert_eq!(fixture.wait(&child), Some(0));
    assert_eq!(fixture.meta(&child)["parent_handle"], parent.as_str());
    assert!(!marker.exists(), "the reinstalled executable ran");
    assert_eq!(fixture.decoy_calls(), "");
}
