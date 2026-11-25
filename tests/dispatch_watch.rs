//! A dispatch from a Codex caller arms that caller's completion watch once the
//! run is launched, so the caller learns of the result without a separate
//! `watch` step or a poll loop. Every outcome of that arm is reported beside a
//! successful dispatch: armed, opted out, no resolvable caller, or a failed
//! arm with its exact recovery command.
//!
//! The fake `claude` backend holds its run open while the fixture's hold file
//! exists, and the fake `codex` answers only `codex queue`, logging each call,
//! so no test reaches a real Codex thread.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use agent_delegate::events::{self, COLLECT_CONSUMER};
use agent_delegate::{
    completion_notification_message, inspect_completion_watch, CompletionWatchEvidence,
    CompletionWatchState, RunPaths, RunStore,
};
use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const THREAD: &str = "019f0000-0000-7000-8000-0000000000a1";

const CALLER_VARIABLES: [&str; 7] = [
    "CLAUDE_CODE_SESSION_ID",
    "CLAUDE_CODE_MESSAGING_SOCKET",
    "CLAUDE_CODE_MESSAGING_TOKEN",
    "CODEX_THREAD_ID",
    "PI_SESSION_ID",
    "OPENCODE_SESSION",
    "ANTIGRAVITY_CONVERSATION_ID",
];

const FAKE_CODEX: &str = r#"#!/bin/sh
set -eu
printf '%s\n' "$*" >> "$WATCH_CODEX_CALLS"
if [ "$1" = queue ] && [ "${2:-}" = --help ]; then
  if [ "${WATCH_QUEUE_UNSUPPORTED:-0}" = 1 ]; then
    printf '%s\n' 'legacy codex queue has no thread target'
    exit 0
  fi
  printf '%s\n' 'Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>'
  if [ -n "${WATCH_PIPE_HOLD:-}" ]; then
    (while [ -e "$WATCH_PIPE_HOLD" ]; do sleep 0.1; done) &
  fi
  exit 0
fi
if [ "$1" = queue ]; then
  printf '%s\n' 'queued message id=fixture'
  if [ -n "${WATCH_QUEUE_PIPE_HOLD:-}" ]; then
    (while [ -e "$WATCH_QUEUE_PIPE_HOLD" ]; do sleep 0.1; done) &
  fi
  exit 0
fi
exit 2
"#;

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    repo: PathBuf,
    brief: PathBuf,
    hold: PathBuf,
    calls: PathBuf,
}

impl Fixture {
    fn new() -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/dispatch-watch-tests-{}-{}",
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
        // These fixtures exercise transport and caller state independently of systemd.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        let hold = root.join("hold");
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(
            &bin.join("claude"),
            format!(
                r#"#!/bin/sh
IFS= read -r prompt
session="$CLAUDE_CONFIG_DIR/projects/fixture/00000000-0000-4000-8000-000000000001.jsonl"
mkdir -p "${{session%/*}}"
printf '%s\n' '{{"type":"user","uuid":"u1","sessionId":"00000000-0000-4000-8000-000000000001","promptSource":"sdk","message":{{"role":"user","content":"brief"}}}}' >> "$session"
[ "${{FAKE_SILENT:-0}}" = 1 ] || printf '%s\n' '{{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-000000000001"}}'
while [ -e '{}' ]; do sleep 0.05; done
printf '%s\n' '{{"type":"assistant","uuid":"a1","sessionId":"00000000-0000-4000-8000-000000000001","message":{{"id":"m1","role":"assistant","content":[{{"type":"text","text":"done"}}]}}}}' >> "$session"
[ "${{FAKE_SILENT:-0}}" = 1 ] || printf '%s\n' '{{"type":"result","session_id":"00000000-0000-4000-8000-000000000001","result":"done"}}'
"#,
                hold.display()
            ),
        );
        executable::write_executable(&bin.join("codex"), FAKE_CODEX);
        let calls = root.join("codex-calls");
        // Room for the several live runs a watch arms: this host shares one
        // ledger and charges each run its whole request.
        let config = root.join("config/agent-delegate");
        fs::create_dir_all(&config).unwrap();
        fs::write(config.join("config.json"), r#"{"memory_total":"64G"}"#).unwrap();
        Self {
            root,
            bin,
            state,
            repo,
            brief,
            hold,
            calls,
        }
    }

    /// A command isolated from every native store and caller variable of the
    /// environment running the tests.
    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("HOME", self.root.join("home"))
            .env("XDG_STATE_HOME", &self.state)
            .env("XDG_CONFIG_HOME", self.root.join("config"))
            .env("XDG_DATA_HOME", self.root.join("xdg-data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.root.join("codex-home"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("WATCH_CODEX_CALLS", &self.calls);
        for name in CALLER_VARIABLES {
            command.env_remove(name);
        }
        command
    }

    /// The same command run from inside Codex thread `thread`.
    fn codex_caller(&self, thread: &str) -> Command {
        let mut command = self.command();
        command.env("CODEX_THREAD_ID", thread);
        command
    }

    /// Record `thread` in the native Codex store so discovery resolves it.
    fn codex_session(&self, thread: &str) {
        let path = self
            .root
            .join("codex-home/sessions/2026/10/24")
            .join(format!("rollout-2026-10-24T12-00-00-000Z-{thread}.jsonl"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let record = serde_json::json!({"type": "session_meta", "payload": {"id": thread}});
        fs::write(path, format!("{record}\n")).unwrap();
    }

    fn run(&self, mut command: Command) -> Command {
        command
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--repo",
            ])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief);
        command
    }

    fn paths(&self, handle: &str) -> RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn hold(&self) {
        fs::write(&self.hold, "").unwrap();
    }

    fn release(&self) {
        let _ = fs::remove_file(&self.hold);
    }

    fn await_finished(&self, handle: &str) {
        let paths = self.paths(handle);
        run_wait::until(&paths, "finished run", || {
            events::pending(&paths, COLLECT_CONSUMER)
                .ok()
                .flatten()
                .is_some()
        });
    }

    fn queue_calls(&self) -> Vec<String> {
        fs::read_to_string(&self.calls)
            .unwrap_or_default()
            .lines()
            .filter(|line| line.starts_with("queue --thread "))
            .map(str::to_owned)
            .collect()
    }

    fn codex_calls(&self) -> String {
        fs::read_to_string(&self.calls).unwrap_or_default()
    }

    fn hook(&self, thread: &str, prompt: &str) -> Output {
        let mut child = self
            .command()
            .args(["hook", "codex"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let input = serde_json::json!({
            "hook_event_name": "UserPromptSubmit",
            "session_id": thread,
            "prompt": prompt,
        });
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.to_string().as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        output
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.release();
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Run a dispatch command, require success, and return its stdout.
#[track_caller]
fn dispatched(mut command: Command) -> String {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "dispatch failed with {:?}: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap()
}

fn handle(stdout: &str) -> String {
    stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .expect("dispatch printed a handle")
        .to_owned()
}

fn watch_lines(stdout: &str) -> Vec<&str> {
    stdout
        .lines()
        .filter(|line| line.starts_with("watch:") || line.starts_with("rearm:"))
        .collect()
}

fn wait_line(stdout: &str, handle: &str) -> bool {
    stdout
        .lines()
        .any(|line| line == format!("wait:    agent-delegate wait {handle}"))
}

/// Wait until the run's watcher has recorded a terminal notification state.
fn notified(paths: &RunPaths) -> agent_delegate::CompletionWatch {
    notified_within(paths, Duration::from_secs(30))
}

/// [`notified`] with a caller-chosen bound, for a watcher whose own deadline
/// is the one under test.
fn notified_within(paths: &RunPaths, bound: Duration) -> agent_delegate::CompletionWatch {
    let deadline = Instant::now() + bound;
    loop {
        if let Some(watch) = paths.read_completion_watch().unwrap() {
            if matches!(
                watch.state,
                CompletionWatchState::Queued | CompletionWatchState::Failed
            ) {
                return watch;
            }
        }
        assert!(
            Instant::now() < deadline,
            "the watcher of {} recorded no terminal notification state",
            paths.handle
        );
        thread::sleep(Duration::from_millis(20));
    }
}

/// Require a live watch for the fixture thread on `handle`, as the wait guard
/// would verify it.
#[track_caller]
fn assert_live_watch(fixture: &Fixture, handle: &str) {
    let paths = fixture.paths(handle);
    match inspect_completion_watch(&paths).unwrap() {
        CompletionWatchEvidence::Live(watch) => {
            assert_eq!(watch.notify_target.harness, "codex");
            assert_eq!(watch.notify_target.session_id, THREAD);
            assert_eq!(watch.state, CompletionWatchState::Armed);
        }
        other => panic!("{handle} has no live watch: {other:?}"),
    }
}

/// Claim: a `run` dispatched from a resolvable Codex thread returns with a
/// live completion watch for that thread, says so in one line where the
/// `wait` hint would be, and the watch queues one wake when the run ends.
/// Rejects a dispatch that leaves watching to a separate step, which is what
/// lets a lead that forgets it fall back to polling.
#[test]
fn a_codex_caller_run_returns_with_a_live_watch() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);
    fixture.hold();

    let stdout = dispatched(fixture.run(fixture.codex_caller(THREAD)));
    let handle = handle(&stdout);
    assert_eq!(
        watch_lines(&stdout),
        vec![format!("watch:   armed for codex:{THREAD}")],
        "{stdout}"
    );
    assert!(!wait_line(&stdout, &handle), "{stdout}");
    assert_live_watch(&fixture, &handle);
    assert!(fixture.queue_calls().is_empty());

    fixture.release();
    let watch = notified(&fixture.paths(&handle));
    assert_eq!(watch.state, CompletionWatchState::Queued);
    assert_eq!(watch.terminal_status, Some(0));
    let calls = fixture.queue_calls();
    assert_eq!(calls.len(), 1, "{calls:?}");
    assert!(calls[0].starts_with(&format!("queue --thread {THREAD} --message ")));
}

/// Claim: `--no-watch` dispatches without arming anything and keeps the
/// synchronous `wait` hint. Rejects an opt-out that still arms, which would
/// make the wait guard refuse the caller's deliberate `wait`.
#[test]
fn no_watch_dispatches_without_a_watch() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);

    let mut command = fixture.run(fixture.codex_caller(THREAD));
    command.arg("--no-watch");
    let stdout = dispatched(command);
    let handle = handle(&stdout);
    assert!(watch_lines(&stdout).is_empty(), "{stdout}");
    assert!(wait_line(&stdout, &handle), "{stdout}");
    assert_eq!(
        fixture.paths(&handle).read_completion_watch().unwrap(),
        None
    );
    assert_eq!(fixture.codex_calls(), "", "--no-watch consulted codex");

    let output = fixture
        .codex_caller(THREAD)
        .args(["wait", &handle, "--timeout", "30"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    assert_eq!(String::from_utf8_lossy(&output.stdout).trim_end(), "done");
}

/// Claim: a dispatch whose caller has no resolvable Codex session still
/// launches, and states plainly that no completion notification is armed and
/// why; a caller of another harness, whose adapter collects results its own
/// way, is told nothing. Rejects a refused dispatch, a silent missing
/// notification for a Codex thread, and a watch armed for some other session.
#[test]
fn an_unresolvable_caller_dispatches_with_the_no_notification_statement() {
    let fixture = Fixture::new();
    let unknown = "019f0000-0000-7000-8000-0000000000ff";
    // A recorded session the unknown thread is a prefix of must not answer.
    fixture.codex_session(&format!("{unknown}0"));

    let stdout = dispatched(fixture.run(fixture.codex_caller(unknown)));
    let unresolved = handle(&stdout);
    let lines = watch_lines(&stdout);
    assert_eq!(lines.len(), 1, "{stdout}");
    assert!(
        lines[0].starts_with(&format!(
            "watch:   no completion notification is armed: codex session {unknown} does not resolve: "
        )),
        "{stdout}"
    );
    assert!(wait_line(&stdout, &unresolved), "{stdout}");

    let stdout = dispatched(fixture.run(fixture.command()));
    let uncalled = handle(&stdout);
    assert_eq!(
        watch_lines(&stdout),
        vec!["watch:   no completion notification is armed: no caller session is recorded"],
        "{stdout}"
    );

    let mut command = fixture.codex_caller(THREAD);
    command.env(
        "CLAUDE_CODE_SESSION_ID",
        "30000000-0000-4000-8000-000000000001",
    );
    let stdout = dispatched(fixture.run(command));
    let ambiguous = handle(&stdout);
    assert_eq!(
        watch_lines(&stdout),
        vec!["watch:   no completion notification is armed: the session variables name more than one caller"],
        "{stdout}"
    );

    let mut command = fixture.run(fixture.command());
    command.args([
        "--caller-harness",
        "claude",
        "--caller-session",
        "30000000-0000-4000-8000-000000000001",
    ]);
    let stdout = dispatched(command);
    let quiet = handle(&stdout);
    assert!(watch_lines(&stdout).is_empty(), "{stdout}");
    assert!(wait_line(&stdout, &quiet), "{stdout}");

    for handle in [&unresolved, &uncalled, &ambiguous, &quiet] {
        assert_eq!(fixture.paths(handle).read_completion_watch().unwrap(), None);
    }
    assert_eq!(
        fixture.codex_calls(),
        "",
        "an unresolved caller reached codex"
    );
}

/// Claim: a watch that fails to arm is reported beside a dispatch that still
/// exits 0, with the exact `watch --rearm` command, and the run proceeds to
/// its end; that command then arms the watch. Rejects a dispatch failed or a
/// run cancelled because its notification could not be armed.
#[test]
fn an_arming_failure_is_reported_beside_a_successful_dispatch() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);
    fixture.hold();

    let mut command = fixture.run(fixture.codex_caller(THREAD));
    command.env("WATCH_QUEUE_UNSUPPORTED", "1");
    let output = command.output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let handle = handle(&stdout);
    let lines = watch_lines(&stdout);
    assert_eq!(lines.len(), 2, "{stdout}");
    assert!(
        lines[0].starts_with(&format!(
            "watch:   no completion notification is armed: arming for codex:{THREAD} failed: "
        )),
        "{stdout}"
    );
    assert!(lines[0].contains("codex queue"), "{stdout}");
    let rearm = format!("agent-delegate watch {handle} --notify {THREAD} --rearm");
    assert_eq!(lines[1], format!("rearm:   {rearm}"));
    assert!(wait_line(&stdout, &handle), "{stdout}");

    let paths = fixture.paths(&handle);
    assert!(paths.read_exit().unwrap().is_none(), "the run was ended");
    fixture.release();
    fixture.await_finished(&handle);
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
    assert!(fixture.queue_calls().is_empty());

    let output = fixture
        .command()
        .args(rearm.split(' ').skip(1))
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(notified(&paths).state, CompletionWatchState::Queued);
    assert_eq!(fixture.queue_calls().len(), 1);
}

/// Claim: a capability check whose `codex` exits but leaves a descendant
/// holding its output pipe cannot hold dispatch past the arming deadline;
/// dispatch returns with the arming failure and its rearm command. Rejects
/// output collection that waits for every pipe holder to exit.
#[test]
fn a_pipe_held_past_the_capability_check_bounds_dispatch() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);
    let pipe_hold = fixture.root.join("pipe-hold");
    fs::write(&pipe_hold, "").unwrap();

    let mut command = fixture.run(fixture.codex_caller(THREAD));
    let mut child = command
        .env("WATCH_PIPE_HOLD", &pipe_hold)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while child.try_wait().unwrap().is_none() {
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = fs::remove_file(&pipe_hold);
            panic!("dispatch was still blocked after 30s by a held capability pipe");
        }
        thread::sleep(Duration::from_millis(50));
    }
    fs::remove_file(&pipe_hold).unwrap();
    let output = child.wait_with_output().unwrap();
    assert_eq!(
        output.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    let handle = handle(&stdout);
    let lines = watch_lines(&stdout);
    assert_eq!(lines.len(), 2, "{stdout}");
    assert!(
        lines[0].starts_with(&format!(
            "watch:   no completion notification is armed: arming for codex:{THREAD} failed: "
        )) && lines[0].contains("output stayed open past"),
        "{stdout}"
    );
    assert_eq!(
        lines[1],
        format!("rearm:   agent-delegate watch {handle} --notify {THREAD} --rearm")
    );
    fixture.await_finished(&handle);
}

/// Claim: a `codex queue` that accepts the wake and exits 0 records the watch
/// `queued` even while a descendant it started keeps its output open. Rejects
/// a known successful exit recorded as a failed, uncertain delivery, which
/// invites a rearm that duplicates the accepted wake.
#[test]
fn a_successful_queue_with_held_output_is_recorded_queued() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);
    fixture.hold();
    let pipe_hold = fixture.root.join("queue-pipe-hold");
    fs::write(&pipe_hold, "").unwrap();

    let mut command = fixture.run(fixture.codex_caller(THREAD));
    command.env("WATCH_QUEUE_PIPE_HOLD", &pipe_hold);
    let handle = handle(&dispatched(command));
    assert_live_watch(&fixture, &handle);
    fixture.release();
    // Past the 30s queue deadline, so a status lost to held output shows as
    // the recorded failure rather than as this wait timing out.
    let watch = notified_within(&fixture.paths(&handle), Duration::from_secs(45));
    fs::remove_file(&pipe_hold).unwrap();
    assert_eq!(watch.state, CompletionWatchState::Queued, "{watch:?}");
    assert!(!watch.delivery_uncertain);
    assert_eq!(fixture.queue_calls().len(), 1);
}

/// Claim: `resume`, `fork` and `rerun` each arm their own run's watch for a
/// Codex caller, exactly as `run` does. Rejects arming wired into `run` alone.
#[test]
fn resume_fork_and_rerun_each_arm_their_run() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);

    let mut parent = fixture.run(fixture.codex_caller(THREAD));
    parent.arg("--no-watch");
    let parent = handle(&dispatched(parent));
    fixture.await_finished(&parent);

    let mut silent = fixture.run(fixture.codex_caller(THREAD));
    silent
        .args(["--no-watch", "--first-output-timeout", "0"])
        .env("FAKE_SILENT", "1");
    fixture.hold();
    let stalled = handle(&dispatched(silent));

    let mut followed = Vec::new();
    for mode in ["resume", "fork"] {
        let mut command = fixture.codex_caller(THREAD);
        command.args([mode, &parent, "--brief"]).arg(&fixture.brief);
        followed.push((mode, dispatched(command)));
    }
    let mut command = fixture.codex_caller(THREAD);
    command.args(["rerun", &stalled]);
    followed.push(("rerun", dispatched(command)));

    for (mode, stdout) in &followed {
        let handle = handle(stdout);
        assert_eq!(
            watch_lines(stdout),
            vec![format!("watch:   armed for codex:{THREAD}")],
            "{mode}: {stdout}"
        );
        assert_live_watch(&fixture, &handle);
    }
    assert_eq!(
        fixture.paths(&parent).read_completion_watch().unwrap(),
        None
    );
    assert_eq!(
        fixture.paths(&stalled).read_completion_watch().unwrap(),
        None
    );

    fixture.release();
    for (_, stdout) in &followed {
        assert_eq!(
            notified(&fixture.paths(&handle(stdout))).state,
            CompletionWatchState::Queued
        );
    }
    assert_eq!(fixture.queue_calls().len(), followed.len());
}

/// Claim: once dispatch has armed the watch, an ordinary `wait` from the
/// watched thread is refused as the guard intends, and a deliberate `wait
/// --allow-watched-wait` blocks and collects the terminal result exactly once:
/// the wake the watcher then queues is rejected as stale, and the hook
/// attaches nothing more. Rejects an auto-armed watch that breaks deliberate
/// synchronous collection or delivers the collected result a second time.
#[test]
fn a_deliberate_wait_after_an_auto_armed_watch_collects_once() {
    let fixture = Fixture::new();
    fixture.codex_session(THREAD);
    fixture.hold();

    let handle = handle(&dispatched(fixture.run(fixture.codex_caller(THREAD))));
    assert_live_watch(&fixture, &handle);
    let paths = fixture.paths(&handle);
    run_wait::until(&paths, "first artifact", || {
        fs::metadata(&paths.log).is_ok_and(|log| log.len() > 0)
    });

    let refused = fixture
        .codex_caller(THREAD)
        .args(["wait", &handle])
        .output()
        .unwrap();
    assert_eq!(refused.status.code(), Some(3));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("completion-watch-active"));
    assert!(paths.read_exit().unwrap().is_none());

    let waiter = fixture
        .codex_caller(THREAD)
        .args([
            "wait",
            &handle,
            "--allow-watched-wait",
            "--reason",
            "collecting synchronously",
        ])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    fixture.release();
    let collected = waiter.wait_with_output().unwrap();
    assert_eq!(
        collected.status.code(),
        Some(0),
        "{}",
        String::from_utf8_lossy(&collected.stderr)
    );
    let report = String::from_utf8(collected.stdout).unwrap();
    assert_eq!(report.trim_end(), "done", "{report}");

    assert_eq!(notified(&paths).state, CompletionWatchState::Queued);
    assert_eq!(fixture.queue_calls().len(), 1);
    let wake = fixture.hook(THREAD, &completion_notification_message(THREAD));
    let answer: serde_json::Value = serde_json::from_slice(&wake.stdout).unwrap();
    assert_eq!(answer["decision"], "block", "{answer}");
    assert!(answer.get("hookSpecificOutput").is_none(), "{answer}");
    assert!(fixture.hook(THREAD, "next instruction").stdout.is_empty());
}
