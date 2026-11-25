//! Every adapter records the stages a run's result passes on its way to a
//! caller as `notified` events, and the delivery report counts the caller's
//! provider requests in the turns those deliveries opened.
//!
//! The fake `claude` backend holds its run open while the fixture's hold file
//! exists, and the fake `codex` answers only `codex queue`, logging each call,
//! copying every run's event log as the queue found it, and failing the call
//! when `WATCH_QUEUE_FAIL=1`, so no test reaches a real Codex thread.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/run_wait.rs"]
mod run_wait;
#[path = "common/slice_guard.rs"]
mod slice_guard;
#[path = "common/stage_writers.rs"]
mod stage_writers;

use agent_delegate::events::{self, RunState, COLLECT_CONSUMER};
use agent_delegate::{completion_notification_message, CompletionWatchState, RunPaths, RunStore};
use chrono::{DateTime, Duration as Span, SecondsFormat, Utc};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

const THREAD: &str = "019f0000-0000-7000-8000-0000000000d1";
const UNRECORDED_THREAD: &str = "019f0000-0000-7000-8000-0000000000d2";
const CLAUDE_SESSION: &str = "00000000-0000-4000-8000-0000000000d3";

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
  printf '%s\n' 'Usage: codex queue [OPTIONS] --thread <THREAD> --message <TEXT>'
  exit 0
fi
if [ "$1" = queue ]; then
  cat "$XDG_STATE_HOME"/agent-delegate/runs/*/events.jsonl > "$WATCH_QUEUE_SNAPSHOT"
  if [ "${WATCH_QUEUE_FAIL:-0}" = 1 ]; then
    printf '%s\n' 'queue refused' >&2
    exit 1
  fi
  printf '%s\n' 'queued message id=fixture'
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
            "target/delivery-stage-tests-{}-{}",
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
printf '%s\n' '{{"type":"system","subtype":"init","session_id":"00000000-0000-4000-8000-000000000001"}}'
while [ -e '{}' ]; do sleep 0.05; done
printf '%s\n' '{{"type":"result","session_id":"00000000-0000-4000-8000-000000000001","result":"done"}}'
"#,
                hold.display()
            ),
        );
        executable::write_executable(&bin.join("codex"), FAKE_CODEX);
        let calls = root.join("codex-calls");
        let fixture = Self {
            root,
            bin,
            state,
            repo,
            brief,
            hold,
            calls,
        };
        fixture.write_rollout(THREAD, &[]);
        fixture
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
            .env("XDG_DATA_HOME", self.root.join("xdg-data"))
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.root.join("codex-home"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            )
            .env("WATCH_CODEX_CALLS", &self.calls)
            .env("WATCH_QUEUE_SNAPSHOT", self.root.join("queue-snapshot"));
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

    /// Write `thread`'s rollout in the native Codex store: its session
    /// header, then `records`.
    fn write_rollout(&self, thread: &str, records: &[Value]) {
        let path = self
            .root
            .join("codex-home/sessions/2026/10/24")
            .join(format!("rollout-2026-10-24T12-00-00-000Z-{thread}.jsonl"));
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut text = format!(
            "{}\n",
            json!({"timestamp": "2026-10-24T12:00:00.000Z", "type": "session_meta", "payload": {"id": thread}})
        );
        for record in records {
            text.push_str(&format!("{record}\n"));
        }
        fs::write(path, text).unwrap();
    }

    /// Dispatch a held run from Codex thread `thread`, arming its watch
    /// unless `watch` is false.
    fn dispatch(&self, thread: &str, watch: bool) -> String {
        self.dispatch_with(self.codex_caller(thread), watch)
    }

    fn dispatch_with(&self, mut command: Command, watch: bool) -> String {
        fs::write(&self.hold, "").unwrap();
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
        if !watch {
            command.arg("--no-watch");
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "dispatch failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .expect("dispatch printed a handle")
            .to_owned()
    }

    fn release(&self) {
        let _ = fs::remove_file(&self.hold);
    }

    fn paths(&self, handle: &str) -> RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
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

    fn hook(&self, thread: &str, prompt: &str) -> Output {
        let mut child = self
            .command()
            .args(["hook", "codex"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let input = json!({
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

    /// Run `command` with every stage append stalled past Codex's
    /// five-second hook timeout, and return its output if it exits within
    /// that timeout. A command that outlasts it is killed.
    fn within_hook_timeout(&self, mut command: Command, stdin: &str) -> Option<Output> {
        let mut child = command
            .env("AGENT_DELEGATE_STAGE_DELAY_MS", "6000")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(stdin.as_bytes())
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        while child.try_wait().unwrap().is_none() {
            if Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                return None;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let output = child.wait_with_output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        Some(output)
    }

    fn report(&self, args: &[&str]) -> Value {
        let output = self
            .command()
            .args(["delivery", "--json"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "delivery failed: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        serde_json::from_slice(&output.stdout).unwrap()
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.release();
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// The run's `notified` events, in order, once every stage writer handed
/// one of them has finished.
fn stages(paths: &RunPaths) -> Vec<events::RunEvent> {
    stage_writers::settle(&paths.dir);
    events::read(paths)
        .unwrap()
        .into_iter()
        .filter(|event| event.kind == "notified")
        .collect()
}

/// The run's stages from `adapter`, as `stage` names.
fn stage_names(paths: &RunPaths, adapter: &str) -> Vec<String> {
    stages(paths)
        .iter()
        .filter(|event| event.data["adapter"] == adapter)
        .map(|event| event.data["stage"].as_str().unwrap().to_owned())
        .collect()
}

/// Wait until the run's watcher has recorded a terminal notification state.
fn watch_settled(paths: &RunPaths) -> CompletionWatchState {
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        if let Some(watch) = paths.read_completion_watch().unwrap() {
            if matches!(
                watch.state,
                CompletionWatchState::Queued | CompletionWatchState::Failed
            ) {
                return watch.state;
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

fn codex_caller() -> Value {
    json!({"harness": "codex", "session": THREAD})
}

/// Claim: a watcher whose `codex queue` succeeds records `released` and then
/// `transport-accepted` for the `codex-hook` consumer of the thread, after
/// the run's terminal event. Rejects a watcher that queues a wake and leaves
/// no record of it, which is what keeps wake costs unmeasurable.
#[test]
fn a_queued_wake_records_released_then_transport_accepted() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, true);
    fixture.release();
    let paths = fixture.paths(&handle);
    assert_eq!(watch_settled(&paths), CompletionWatchState::Queued);

    let recorded = stages(&paths);
    assert_eq!(
        stage_names(&paths, "codex-watch"),
        ["released", "transport-accepted"],
        "{recorded:#?}"
    );
    let terminal = events::read(&paths)
        .unwrap()
        .into_iter()
        .find(|event| events::is_terminal(&event.kind))
        .unwrap();
    for event in &recorded {
        assert_eq!(event.data["consumer"], "codex-hook");
        assert_eq!(event.data["caller"], codex_caller());
        assert!(event.seq > terminal.seq, "{event:?} precedes the terminal");
    }
}

/// Claim: a watcher whose `codex queue` fails records `released` and then
/// `suppressed` carrying the queue error, never `transport-accepted`.
/// Rejects a failed wake that reads as sent or leaves no trace.
#[test]
fn a_failed_queue_records_suppressed_with_the_error() {
    let fixture = Fixture::new();
    let mut command = fixture.codex_caller(THREAD);
    command.env("WATCH_QUEUE_FAIL", "1");
    let handle = fixture.dispatch_with(command, true);
    fixture.release();
    let paths = fixture.paths(&handle);
    assert_eq!(watch_settled(&paths), CompletionWatchState::Failed);

    assert_eq!(
        stage_names(&paths, "codex-watch"),
        ["released", "suppressed"]
    );
    let suppressed = stages(&paths).pop().unwrap();
    let detail = suppressed.data["detail"].as_str().unwrap();
    assert!(detail.starts_with("Codex queue failed:"), "{detail}");
}

/// Claim: `hook codex` records `context-emitted` on each run whose result it
/// printed as context, and a rejected stale wake records `suppressed` on the
/// run already taken. Rejects a hook whose emission and whose block both
/// leave the same empty record, which would make a blocked wake
/// indistinguishable from an empty one.
#[test]
fn the_hook_records_emitted_context_and_a_rejected_wake() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);

    let output = fixture.hook(THREAD, "continue");
    assert!(String::from_utf8_lossy(&output.stdout).contains(&handle));
    assert_eq!(stage_names(&paths, "codex-hook"), ["context-emitted"]);
    let emitted = stages(&paths).pop().unwrap();
    assert_eq!(emitted.data["consumer"], "codex-hook");
    assert_eq!(emitted.data["caller"], codex_caller());

    let output = fixture.hook(THREAD, &completion_notification_message(THREAD));
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["decision"], "block");
    assert_eq!(
        stage_names(&paths, "codex-hook"),
        ["context-emitted", "suppressed"]
    );
    assert_eq!(stages(&paths).pop().unwrap().data["detail"], "stale-wake");
}

/// Claim: `hook codex` answers, and acknowledges what it emitted, within
/// Codex's five-second hook timeout while every stage append stalls for six
/// seconds, and both stages still reach the log. Rejects a hook whose answer
/// or acknowledgement waits on its own stage telemetry, which times the hook
/// out and loses the block or the context it was delivering.
#[test]
fn a_stalled_stage_append_delays_no_hook_answer() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);
    let mut hook = fixture.command();
    hook.args(["hook", "codex"]);
    let prompt = |prompt: &str| {
        json!({"hook_event_name": "UserPromptSubmit", "session_id": THREAD, "prompt": prompt})
            .to_string()
    };

    let output = fixture
        .within_hook_timeout(hook, &prompt("continue"))
        .expect("the hook answered within its timeout");
    assert!(String::from_utf8_lossy(&output.stdout).contains(&handle));
    assert!(events::pending(&paths, "codex-hook").unwrap().is_none());

    let mut hook = fixture.command();
    hook.args(["hook", "codex"]);
    let output = fixture
        .within_hook_timeout(hook, &prompt(&completion_notification_message(THREAD)))
        .expect("the hook rejected the stale wake within its timeout");
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["decision"], "block");

    assert_eq!(
        stage_names(&paths, "codex-hook"),
        ["context-emitted", "suppressed"]
    );
}

/// Claim: `hook codex` answers and exits within Codex's five-second hook
/// timeout while the watcher's stage writer holds the run's locks through a
/// slow fsync, and the run it could not read stays pending, unrejected, for
/// the next prompt. Rejects a hook whose scan waits on the lock a stage
/// append in progress holds, which times the hook out on the wake the
/// watcher just queued.
#[test]
fn a_stage_append_holding_the_run_lock_delays_no_hook_answer() {
    let fixture = Fixture::new();
    let mut dispatch = fixture.codex_caller(THREAD);
    dispatch.env("AGENT_DELEGATE_STAGE_SYNC_DELAY_MS", "7000");
    let handle = fixture.dispatch_with(dispatch, true);
    fixture.release();
    let paths = fixture.paths(&handle);
    let deadline = Instant::now() + Duration::from_secs(30);
    while !fs::read_to_string(&paths.events)
        .unwrap()
        .contains("\"stage\":\"released\"")
    {
        assert!(Instant::now() < deadline, "the watcher recorded no release");
        thread::sleep(Duration::from_millis(10));
    }
    assert!(stage_writers::running(&paths.dir));

    let mut hook = fixture.command();
    hook.args(["hook", "codex"]);
    let wake = json!({"hook_event_name": "UserPromptSubmit", "session_id": THREAD,
        "prompt": completion_notification_message(THREAD)});
    let output = fixture
        .within_hook_timeout(hook, &wake.to_string())
        .expect("the hook answered within its timeout");
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(&format!("skip {handle}")),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(stage_writers::running(&paths.dir));

    stage_writers::settle(&paths.dir);
    assert!(events::pending(&paths, "codex-hook").unwrap().is_some());
    let output = fixture.hook(THREAD, "continue");
    assert!(String::from_utf8_lossy(&output.stdout).contains(&handle));
}

/// Controls holding one automatic follow-up launch whose keeper is gone, so
/// the next reader of the run's outcomes rejects it.
fn orphaned_launch_controls() -> Value {
    json!({"follow_up": [{"command_id": "orphaned-launch", "requester": null,
        "digest": "fixture", "outcome": "accepted", "detail": null,
        "keeper": {"pid": 1_073_741_823_u32, "start_time_ticks": 1,
            "boot_id": fs::read_to_string("/proc/sys/kernel/random/boot_id").unwrap().trim()}}]})
}

/// Whether process `pid` holds a descriptor open on `path`.
fn holds_open(pid: u32, path: &Path) -> bool {
    fs::read_dir(format!("/proc/{pid}/fd"))
        .into_iter()
        .flatten()
        .flatten()
        .any(|fd| fs::read_link(fd.path()).is_ok_and(|target| target == path))
}

fn flock(file: &fs::File, operation: i32) -> bool {
    use std::os::fd::AsRawFd;
    unsafe { libc::flock(file.as_raw_fd(), operation) == 0 }
}

#[track_caller]
fn wait_for(label: &str, mut done: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !done() {
        assert!(Instant::now() < deadline, "{label}");
        thread::sleep(Duration::from_millis(1));
    }
}

/// Submit the bare wake for a run holding an orphaned follow-up launch and,
/// once the hook's scan has read the run, let a stage writer take the run's
/// locks and hold them through a slow fsync before the hook reconciles the
/// launch. Returns the hook's output, which must arrive within Codex's
/// five-second timeout, and how long the hook took, once the writer is done.
fn wake_racing_a_stage_writer(fixture: &Fixture, paths: &RunPaths) -> (Output, Duration) {
    fs::write(
        paths.dir.join("controls.json"),
        orphaned_launch_controls().to_string(),
    )
    .unwrap();
    // The hook opens the cancellation lock only to reconcile launches, after
    // its scan has read the run, so holding it parks the hook just there.
    let cancel_path = paths.dir.join(".cancel.lock");
    let cancel = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(&cancel_path)
        .unwrap();
    assert!(flock(&cancel, libc::LOCK_EX));
    let began = Instant::now();
    let mut hook = fixture
        .command()
        .args(["hook", "codex"])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let wake = json!({"hook_event_name": "UserPromptSubmit", "session_id": THREAD,
        "prompt": completion_notification_message(THREAD)});
    hook.stdin
        .take()
        .unwrap()
        .write_all(wake.to_string().as_bytes())
        .unwrap();
    wait_for("the hook never reached reconciliation", || {
        holds_open(hook.id(), &cancel_path)
    });

    let stage = json!([{"consumer": "codex-hook", "stage": "released", "adapter": "codex-watch",
        "caller": codex_caller(), "detail": null, "at": Utc::now()}]);
    let mut writer = fixture
        .command()
        .env("AGENT_DELEGATE_STAGE_SYNC_DELAY_MS", "7000")
        .arg("__record-stages")
        .arg("--run-dir")
        .arg(&paths.dir)
        .arg("--stages")
        .arg(stage.to_string())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    wait_for("the stage writer appended nothing", || {
        fs::read_to_string(&paths.events)
            .unwrap()
            .contains("\"stage\":\"released\"")
    });
    let lifecycle = fs::File::open(paths.dir.join(".lifecycle.lock")).unwrap();
    assert!(
        !flock(&lifecycle, libc::LOCK_EX | libc::LOCK_NB),
        "the stage writer released the run's lifecycle lock before the hook reconciled"
    );
    drop(lifecycle);
    assert!(flock(&cancel, libc::LOCK_UN));

    while hook.try_wait().unwrap().is_none() {
        if began.elapsed() >= Duration::from_secs(5) {
            let _ = hook.kill();
            let _ = hook.wait();
            let _ = writer.kill();
            let _ = writer.wait();
            panic!("the hook outlasted Codex's five-second timeout");
        }
        thread::sleep(Duration::from_millis(10));
    }
    let elapsed = began.elapsed();
    let output = hook.wait_with_output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    writer.wait().unwrap();
    (output, elapsed)
}

/// The outcome the run's controls retain for the orphaned launch.
fn orphaned_launch_outcome(paths: &RunPaths) -> String {
    let controls: Value =
        serde_json::from_slice(&fs::read(paths.dir.join("controls.json")).unwrap()).unwrap();
    controls["follow_up"][0]["outcome"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// Claim: a hook that reconciles a pending run's orphaned follow-up launch
/// while a stage writer holds the run's locks through a slow fsync answers
/// with a second to spare inside Codex's five-second timeout, leaves the
/// launch unrejected and the result pending, and the next prompt delivers
/// the result with the launch's rejection. Rejects a hook whose
/// reconciliation waits on those locks past its scan's budget, which times
/// the hook out on the wake and loses its answer.
#[test]
fn a_stage_append_holding_the_run_lock_delays_no_pending_reconciliation() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);
    stage_writers::settle(&paths.dir);

    let (output, elapsed) = wake_racing_a_stage_writer(&fixture, &paths);
    assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert!(
        String::from_utf8_lossy(&output.stderr).contains(&format!("defer {handle}")),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(orphaned_launch_outcome(&paths), "accepted");
    assert!(events::pending(&paths, "codex-hook").unwrap().is_some());

    let output = fixture.hook(THREAD, "continue");
    let context = String::from_utf8_lossy(&output.stdout);
    assert!(context.contains(&handle), "{context}");
    assert!(
        context.contains("follow-up orphaned-launch rejected"),
        "{context}"
    );
}

/// Claim: a bare wake for a collected run whose orphaned follow-up launch
/// the hook reconciles while a stage writer holds the run's locks through a
/// slow fsync is answered with a second to spare inside Codex's five-second
/// timeout, kept rather than blocked, and the next wake is blocked as stale.
/// Rejects a hook whose stale-wake check waits on those locks past its
/// scan's budget, which times the hook out and lets the wake through
/// without its block.
#[test]
fn a_stage_append_holding_the_run_lock_delays_no_collected_reconciliation() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let collected = fixture.command().args(["wait", &handle]).output().unwrap();
    assert!(collected.status.success());
    let paths = fixture.paths(&handle);
    stage_writers::settle(&paths.dir);

    let (output, elapsed) = wake_racing_a_stage_writer(&fixture, &paths);
    assert!(elapsed < Duration::from_secs(4), "{elapsed:?}");
    assert!(
        output.stdout.is_empty(),
        "{}",
        String::from_utf8_lossy(&output.stdout)
    );
    assert_eq!(orphaned_launch_outcome(&paths), "accepted");

    let output = fixture.hook(THREAD, &completion_notification_message(THREAD));
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["decision"], "block", "{answer}");
}

/// Claim: `wait` returns its result, acknowledged, while its `collected`
/// append stalls past Codex's hook timeout. Rejects a collector whose exit
/// waits on the stage that describes the collection.
#[test]
fn a_stalled_stage_append_delays_no_wait() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);
    let mut wait = fixture.codex_caller(THREAD);
    wait.args(["wait", &handle]);

    fixture
        .within_hook_timeout(wait, "")
        .expect("wait returned within the timeout");
    assert!(events::pending(&paths, COLLECT_CONSUMER).unwrap().is_none());
    assert_eq!(stage_names(&paths, "wait"), ["collected"]);
}

/// Claim: the watcher's `codex queue` runs before any of its stages is
/// appended, and the `released` stage it then records keeps the time the
/// watcher decided to notify. Rejects a wake that waits on the event log's
/// lock or fsync before it is sent.
#[test]
fn the_codex_queue_never_waits_on_a_stage_append() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, true);
    fixture.release();
    let paths = fixture.paths(&handle);
    assert_eq!(watch_settled(&paths), CompletionWatchState::Queued);

    let snapshot = fs::read_to_string(fixture.root.join("queue-snapshot")).unwrap();
    assert!(snapshot.contains("\"kind\":\"exited\""), "{snapshot}");
    assert!(!snapshot.contains("\"kind\":\"notified\""), "{snapshot}");
    let recorded = stages(&paths);
    let watch: Vec<_> = recorded
        .iter()
        .filter(|event| event.data["adapter"] == "codex-watch")
        .collect();
    assert_eq!(watch.len(), 2, "{recorded:#?}");
    assert!(observed(watch[0]) <= observed(watch[1]));
    assert!(observed(watch[1]) <= watch[0].ts);
}

/// Claim: `wait` records `collected` for consumer `collect`, attributed to
/// the session it runs in, once: a second `wait` takes nothing and records
/// nothing. Rejects a collection that leaves no stage, and one that counts
/// every re-read as a delivery.
#[test]
fn wait_records_collected_for_its_consumer_once() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);

    for _ in 0..2 {
        let output = fixture
            .codex_caller(THREAD)
            .args(["wait", &handle])
            .output()
            .unwrap();
        assert!(output.status.success());
    }
    let recorded = stages(&paths);
    assert_eq!(recorded.len(), 1, "{recorded:#?}");
    assert_eq!(recorded[0].data["stage"], "collected");
    assert_eq!(recorded[0].data["adapter"], "wait");
    assert_eq!(recorded[0].data["consumer"], COLLECT_CONSUMER);
    assert_eq!(recorded[0].data["caller"], codex_caller());
    assert_eq!(recorded[0].data["detail"], "wait");
}

/// Claim: `events --pending --ack` records `collected` for the consumer it
/// acknowledged. Rejects a recovery collection that the report cannot see.
#[test]
fn pending_ack_records_collected_for_the_named_consumer() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);

    let output = fixture
        .command()
        .args([
            "events",
            "--pending",
            "--consumer",
            "codex-hook",
            "--run",
            &handle,
            "--json",
            "--ack",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    let recorded = stages(&fixture.paths(&handle));
    assert_eq!(recorded.len(), 1, "{recorded:#?}");
    assert_eq!(recorded[0].data["stage"], "collected");
    assert_eq!(recorded[0].data["consumer"], "codex-hook");
    assert_eq!(recorded[0].data["detail"], "events --pending --ack");
}

/// Claim: `notified` records a stage of the known vocabulary for an adapter
/// outside this crate, defaulting the caller to the run's, and refuses an
/// unknown stage or adapter with status 2, recording nothing. Rejects an
/// external record whose vocabulary drifts from the one the report reads.
#[test]
fn notified_records_a_known_stage_and_refuses_an_unknown_one() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);

    let output = fixture
        .command()
        .args([
            "notified",
            "--run",
            &handle,
            "--consumer",
            "lead",
            "--stage",
            "context-emitted",
            "--adapter",
            "claude-plugin",
            "--caller-harness",
            "claude",
            "--caller-session",
            CLAUDE_SESSION,
            "--detail",
            "admitted",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let mut printed: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(printed["kind"], "notified");
    let at: DateTime<Utc> =
        serde_json::from_value(printed["data"]["at"].take()).expect("the stage records when");
    assert!(
        at <= printed["ts"]
            .as_str()
            .unwrap()
            .parse::<DateTime<Utc>>()
            .unwrap()
    );
    printed["data"].as_object_mut().unwrap().remove("at");
    assert_eq!(
        printed["data"],
        json!({"consumer": "lead", "stage": "context-emitted", "adapter": "claude-plugin",
            "caller": {"harness": "claude", "session": CLAUDE_SESSION}, "detail": "admitted"})
    );

    let output = fixture
        .command()
        .args([
            "notified",
            "--run",
            &handle,
            "--consumer",
            "lead",
            "--stage",
            "released",
            "--adapter",
            "pi-extension",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(stages(&paths).pop().unwrap().data["caller"], codex_caller());

    for (stage, adapter) in [("read", "claude-plugin"), ("released", "mcp")] {
        let output = fixture
            .command()
            .args([
                "notified",
                "--run",
                &handle,
                "--consumer",
                "lead",
                "--stage",
                stage,
                "--adapter",
                adapter,
            ])
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(2), "{stage} {adapter}");
    }
    assert_eq!(stages(&paths).len(), 2);
}

/// A rollout record at `ts`.
fn record(ts: DateTime<Utc>, kind: &str, payload: Value) -> Value {
    json!({"timestamp": ts.to_rfc3339_opts(SecondsFormat::Millis, true), "type": kind, "payload": payload})
}

fn turn_started(ts: DateTime<Utc>, id: &str, trigger: &str) -> Value {
    record(
        ts,
        "event_msg",
        json!({"type": "task_started", "turn_id": id,
            "turn_attribution": {"turn_id": id, "turn_trigger": trigger}}),
    )
}

fn turn_complete(ts: DateTime<Utc>, id: &str) -> Value {
    record(
        ts,
        "event_msg",
        json!({"type": "task_complete", "turn_id": id}),
    )
}

fn token_count(ts: DateTime<Utc>, total: u64) -> Value {
    record(
        ts,
        "event_msg",
        json!({"type": "token_count", "info": {"total_token_usage": {"input_tokens": total, "output_tokens": 1}}}),
    )
}

/// When the adapter observed a recorded stage.
fn observed(event: &events::RunEvent) -> DateTime<Utc> {
    serde_json::from_value(event.data["at"].clone()).expect("the stage records when")
}

fn stage_time(paths: &RunPaths, adapter: &str, stage: &str) -> DateTime<Utc> {
    observed(
        &stages(paths)
            .into_iter()
            .find(|event| event.data["adapter"] == adapter && event.data["stage"] == stage)
            .unwrap_or_else(|| panic!("{} records no {adapter} {stage}", paths.handle)),
    )
}

/// Claim: the report counts a Codex caller's provider requests in the
/// queue-triggered turns its runs' wakes opened: a wake whose turn carried
/// the results counts its two `token_count` events, the stale wake the hook
/// blocked counts zero, and no stage is labelled read or understood.
/// Rejects counting turns instead of requests, and a blocked wake read as an
/// empty one.
#[test]
fn the_report_counts_wake_turn_requests_from_the_rollout() {
    let fixture = Fixture::new();
    let first = fixture.dispatch(THREAD, true);
    let second = fixture.dispatch(THREAD, true);
    fixture.release();
    for handle in [&first, &second] {
        assert_eq!(
            watch_settled(&fixture.paths(handle)),
            CompletionWatchState::Queued
        );
    }
    let wake = completion_notification_message(THREAD);
    let output = fixture.hook(THREAD, &wake);
    assert!(String::from_utf8_lossy(&output.stdout).contains("additionalContext"));
    let output = fixture.hook(THREAD, &wake);
    assert!(String::from_utf8_lossy(&output.stdout).contains("block"));

    let emitted = stage_time(&fixture.paths(&first), "codex-hook", "context-emitted");
    let suppressed = [&first, &second]
        .iter()
        .find_map(|handle| {
            stages(&fixture.paths(handle))
                .into_iter()
                .find(|event| event.data["stage"] == "suppressed")
        })
        .map(|event| observed(&event))
        .expect("the blocked wake records suppressed");
    let millisecond = Span::milliseconds(1);
    let carried = emitted - millisecond;
    let blocked = suppressed - millisecond;
    assert!(carried + millisecond * 3 < blocked);
    fixture.write_rollout(
        THREAD,
        &[
            turn_started(carried, "turn-carried", "queue"),
            record(
                carried,
                "response_item",
                json!({"type": "message", "role": "user", "content": [{"type": "input_text", "text": wake}]}),
            ),
            token_count(carried + millisecond, 100),
            token_count(carried + millisecond * 2, 200),
            turn_complete(carried + millisecond * 2, "turn-carried"),
            turn_started(blocked, "turn-blocked", "queue"),
            turn_complete(blocked + millisecond, "turn-blocked"),
        ],
    );

    let report = fixture.report(&["--caller-session", THREAD]);
    assert_eq!(report["schema"], "agent-delegate-delivery/1");
    let callers = report["callers"].as_array().unwrap();
    assert_eq!(callers.len(), 1, "{report:#}");
    let caller = &callers[0];
    assert_eq!(caller["caller"], codex_caller());
    assert_eq!(caller["attribution"], "attributed");
    assert_eq!(caller["requests"], 2, "{report:#}");
    assert_eq!(caller["carrying_nothing_new"], 0, "{report:#}");
    let wakes: Vec<_> = caller["wakes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|wake| {
            (
                wake["turn"].as_str().unwrap(),
                wake["requests"].as_u64().unwrap(),
                wake["outcome"].as_str().unwrap(),
            )
        })
        .collect();
    assert_eq!(
        wakes,
        [
            ("turn-carried", 2, "context-emitted"),
            ("turn-blocked", 0, "suppressed")
        ]
    );
    let text = report.to_string();
    for label in ["\"read\"", "understood"] {
        assert!(!text.contains(label), "{label} in {report:#}");
    }

    let output = fixture
        .command()
        .args(["delivery", "--caller-session", THREAD])
        .output()
        .unwrap();
    let rendered = String::from_utf8(output.stdout).unwrap();
    assert!(
        rendered.starts_with(&format!(
            "caller codex:{THREAD}: 2 lead requests in 2 wake turns, 0 carrying nothing new\n"
        )),
        "{rendered}"
    );
    assert!(rendered.contains(" turn-blocked "), "{rendered}");
    assert!(
        rendered.contains(": 0 requests, suppressed\n"),
        "{rendered}"
    );
}

/// Claim: a caller without a rollout, and a Claude caller whose turns no
/// stage correlates, read as not attributed rather than as zero requests.
/// Rejects a missing recording reported as a delivery that cost nothing.
#[test]
fn an_uncorrelated_caller_reads_as_not_attributed() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    for (harness, session) in [("codex", UNRECORDED_THREAD), ("claude", CLAUDE_SESSION)] {
        let output = fixture
            .command()
            .args([
                "notified",
                "--run",
                &handle,
                "--consumer",
                "lead",
                "--stage",
                "transport-accepted",
                "--adapter",
                "claude-plugin",
                "--caller-harness",
                harness,
                "--caller-session",
                session,
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
    }

    for (session, reason) in [
        (UNRECORDED_THREAD, "recording-missing"),
        (CLAUDE_SESSION, "turn-correlation-unrecorded"),
    ] {
        let report = fixture.report(&["--caller-session", session]);
        let caller = &report["callers"][0];
        assert_eq!(caller["attribution"], "not-attributed", "{report:#}");
        assert_eq!(caller["reason"], reason, "{report:#}");
        assert!(caller.get("requests").is_none(), "{report:#}");
        assert_eq!(caller["runs"][0]["requests"], Value::Null);
    }
}

/// Claim: `notified` events after the terminal one leave every existing
/// reader as it was: the log folds, `events --run` prints each event, the
/// pending answer still names the terminal, and `wait` returns the child's
/// status. Rejects a stage record that breaks readers that do not know it.
#[test]
fn readers_are_unaffected_by_stages_after_the_terminal() {
    let fixture = Fixture::new();
    let handle = fixture.dispatch(THREAD, false);
    fixture.release();
    fixture.await_finished(&handle);
    let paths = fixture.paths(&handle);
    for stage in ["released", "transport-accepted", "suppressed"] {
        let output = fixture
            .command()
            .args([
                "notified",
                "--run",
                &handle,
                "--consumer",
                "lead",
                "--stage",
                stage,
                "--adapter",
                "pi-extension",
            ])
            .output()
            .unwrap();
        assert!(output.status.success());
    }

    let recorded = events::read(&paths).unwrap();
    let state = RunState::fold(&handle, &recorded).unwrap();
    assert_eq!(state.terminal.as_deref(), Some("exited"));
    assert_eq!(recorded.last().unwrap().kind, "notified");

    let output = fixture
        .command()
        .args(["events", "--run", &handle])
        .output()
        .unwrap();
    assert!(output.status.success());
    let lines = String::from_utf8(output.stdout).unwrap();
    assert_eq!(lines.lines().count(), recorded.len());

    let output = fixture
        .command()
        .args([
            "events",
            "--pending",
            "--consumer",
            COLLECT_CONSUMER,
            "--run",
            &handle,
            "--json",
        ])
        .output()
        .unwrap();
    let answer: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(answer["state"], "pending");
    assert_eq!(answer["terminal"]["kind"], "exited");

    let output = fixture
        .command()
        .args(["wait", &handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(0));
    let waited: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(waited["handle"], handle);
}
