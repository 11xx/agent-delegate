#[path = "common/executable.rs"]
mod executable;
#[path = "common/slice_guard.rs"]
mod slice_guard;
#[path = "common/stage_writers.rs"]
mod stage_writers;
use agent_delegate::events::{self, RunEvent, RunState};
use agent_delegate::{
    record_supervisor_failure, spawn_detached_with_supervisor, ExitRecord, FirstArtifact,
    FirstArtifactKind, RunPaths, RunStore,
};
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT: AtomicUsize = AtomicUsize::new(0);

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
            "target/events-tests-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let repo = root.join("repo");
        fs::create_dir_all(&bin).unwrap();
        fs::create_dir_all(&state).unwrap();
        fs::create_dir_all(&repo).unwrap();
        // These fixtures exercise transport and caller state independently of systemd.
        executable::write_executable(
            &bin.join("systemctl"),
            "#!/bin/sh\necho 'fixture manager unavailable' >&2\nexit 1\n",
        );
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        executable::write_executable(&bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n");
        executable::write_executable(&bin.join("claude"), "#!/bin/sh\nIFS= read -r prompt\nif [ -n \"${EVENT_GATE:-}\" ]; then while [ ! -e \"$EVENT_GATE\" ]; do sleep 0.02; done; fi\nprintf '%s\\n' '{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"00000000-0000-4000-8000-000000000001\"}' '{\"type\":\"result\",\"session_id\":\"00000000-0000-4000-8000-000000000001\",\"result\":\"done\"}'\n");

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
            .env("CLAUDE_CONFIG_DIR", self.state.join("claude"))
            .env("CODEX_HOME", self.state.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.state.join("pi"))
            .env(
                "PI_CODING_AGENT_SESSION_DIR",
                self.state.join("pi/sessions"),
            );
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
            "ANTIGRAVITY_CONVERSATION_ID",
            "CLAUDE_CODE_MESSAGING_SOCKET",
            "CLAUDE_CODE_MESSAGING_TOKEN",
        ] {
            command.env_remove(name);
        }
        command
    }

    fn launch(&self, extra: &[&str], gate: Option<&Path>) -> String {
        let mut command = self.command();
        command
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--memory-max",
                "64M",
                "--repo",
            ])
            .arg(&self.repo)
            .arg("--brief")
            .arg(&self.brief)
            .args(extra);
        if let Some(gate) = gate {
            command.env("EVENT_GATE", gate);
        }
        let output = command.output().unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned()
    }

    fn paths(&self, handle: &str) -> agent_delegate::RunPaths {
        RunStore::new(self.state.join("agent-delegate"))
            .paths(handle)
            .unwrap()
    }

    fn finish(&self, handle: &str) {
        let output = self
            .command()
            .args(["wait", handle, "--timeout", "10"])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        stage_writers::settle(&self.paths(handle).dir);
    }

    fn events(&self, handle: &str) -> Vec<RunEvent> {
        events::read(&self.paths(handle)).unwrap()
    }

    fn await_events(&self, handle: &str, count: usize) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while self.events(handle).len() < count {
            assert!(
                Instant::now() < deadline,
                "run {handle} did not reach {count} events"
            );
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn await_event(&self, handle: &str, kind: &str) -> RunEvent {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(event) = self
                .events(handle)
                .into_iter()
                .find(|event| event.kind == kind)
            {
                return event;
            }
            assert!(Instant::now() < deadline, "run did not publish {kind}");
            thread::sleep(Duration::from_millis(10));
        }
    }

    fn follow(&self, args: &[&str]) -> Child {
        self.command()
            .arg("events")
            .args(args)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
    }

    fn arm_live_watch(&self, paths: &RunPaths, session_id: &str) -> Child {
        let codex = self.bin.join("codex");
        executable::write_executable(&codex, "#!/bin/sh\nexit 0\n");

        let mut watch = agent_delegate::CompletionWatch {
            version: agent_delegate::COMPLETION_WATCH_VERSION,
            handle: paths.handle.clone(),
            notify_target: agent_delegate::NotificationTarget {
                session_id: session_id.to_owned(),
                harness: "codex".to_owned(),
            },
            state: agent_delegate::CompletionWatchState::Armed,
            armed_at: Utc::now(),
            watcher_pid: None,
            watcher_boot_id: None,
            watcher_start_time_ticks: None,
            terminal_status: None,
            terminal_end_timestamp: None,
            queued_at: None,
            error: None,
            attempt: 1,
            delivery_uncertain: false,
        };
        fs::write(&paths.completion_watch, serde_json::to_vec(&watch).unwrap()).unwrap();

        let mut watcher = self
            .command()
            .args(["__watch", "--run-dir"])
            .arg(&paths.dir)
            .args(["--attempt", "1"])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let marker_path = paths.dir.join(".watch.ready");
        let deadline = Instant::now() + Duration::from_secs(5);
        let marker = loop {
            if let Ok(contents) = fs::read_to_string(&marker_path) {
                if let Ok(marker) = serde_json::from_str::<Value>(&contents) {
                    if marker["state"] == "ready" {
                        break marker;
                    }
                }
            }
            assert!(
                Instant::now() < deadline,
                "watcher did not publish readiness"
            );
            assert!(
                watcher.try_wait().unwrap().is_none(),
                "watcher exited early"
            );
            thread::sleep(Duration::from_millis(10));
        };
        watch.watcher_pid = marker["watcher_pid"].as_u64().map(|pid| pid as u32);
        watch.watcher_boot_id = marker["watcher_boot_id"].as_str().map(str::to_owned);
        watch.watcher_start_time_ticks = marker["watcher_start_time_ticks"].as_u64();
        assert_eq!(watch.watcher_pid, Some(watcher.id()));
        fs::write(&paths.completion_watch, serde_json::to_vec(&watch).unwrap()).unwrap();
        watcher
    }

    fn manual_run(&self, script: &str, rerouted_from: Option<&str>) -> RunPaths {
        let source = self.launch(&[], None);
        self.finish(&source);
        let mut meta = self.paths(&source).read_meta().unwrap();
        let store = RunStore::new(self.state.join("agent-delegate"));
        let paths = store.create_run(Some("manual"), "claude").unwrap();
        meta.program = "/bin/sh".into();
        meta.argv = vec!["-c".into(), script.into()];
        meta.brief_path = paths.brief.clone();
        meta.label = "manual".into();
        meta.session_id = None;
        meta.child_pid = None;
        meta.first_artifact = None;
        meta.rerouted_from = rerouted_from.map(str::to_owned);
        meta.rerouted_to = None;
        meta.start_timestamp = Utc::now();
        meta.first_output_deadline = meta.start_timestamp + ChronoDuration::seconds(90);
        meta.prompt_on_stdin = false;
        paths.write_meta(&meta).unwrap();
        events::dispatch(&paths, &meta).unwrap();
        // Shell lifecycle checks keep their requested limit and bypass host memory policy.
        agent_delegate::admission::prepare(
            &paths,
            &agent_delegate::admission::Request {
                priority: 0,
                no_wait: false,
                memory_overcommit: true,
                budget: agent_delegate::memory::budget().unwrap(),
            },
        )
        .unwrap();
        paths
    }

    fn start(&self, paths: &RunPaths) -> u32 {
        let announced =
            spawn_detached_with_supervisor(Path::new(env!("CARGO_BIN_EXE_agent-delegate")), paths)
                .unwrap();
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(pid) = paths.read_meta().unwrap().child_pid {
                assert!(pid > 0);
                if announced != 0 {
                    assert_eq!(pid, announced);
                }
                return pid;
            }
            assert!(
                paths.read_exit().unwrap().is_none(),
                "backend never started"
            );
            assert!(Instant::now() < deadline, "backend remained queued");
            thread::sleep(Duration::from_millis(10));
        }
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn kinds(events: &[RunEvent]) -> Vec<&str> {
    events.iter().map(|event| event.kind.as_str()).collect()
}

struct ChildGuard {
    child: Child,
    reaped: bool,
}

impl ChildGuard {
    fn new(child: Child) -> Self {
        Self {
            child,
            reaped: false,
        }
    }

    fn id(&self) -> u32 {
        self.child.id()
    }

    fn take_stderr(&mut self) -> std::process::ChildStderr {
        self.child.stderr.take().expect("waiter stderr is piped")
    }

    fn wait(&mut self) -> std::io::Result<std::process::ExitStatus> {
        let status = self.child.wait()?;
        self.reaped = true;
        Ok(status)
    }
}

impl Drop for ChildGuard {
    fn drop(&mut self) {
        if !self.reaped {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

fn process_state(pid: u32) -> Option<char> {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let (_, fields) = stat.rsplit_once(')')?;
    fields.split_whitespace().next()?.chars().next()
}

fn stop_process(pid: u32) {
    assert_eq!(
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGSTOP) },
        0,
        "could not stop waiter"
    );
    let deadline = Instant::now() + Duration::from_secs(2);
    while process_state(pid) != Some('T') {
        assert!(Instant::now() < deadline, "waiter did not stop");
        thread::sleep(Duration::from_millis(5));
    }
}

fn resume_process(pid: u32) {
    assert_eq!(
        unsafe { libc::kill(pid as libc::pid_t, libc::SIGCONT) },
        0,
        "could not resume waiter"
    );
}

fn hold_lock(path: &Path) -> Child {
    let mut child = Command::new("flock")
        .arg("-x")
        .arg(path)
        .args(["sh", "-c", "printf 'ready\\n'; sleep 0.3"])
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    let mut ready = String::new();
    BufReader::new(child.stdout.as_mut().unwrap())
        .read_line(&mut ready)
        .unwrap();
    assert_eq!(ready, "ready\n");
    child
}

/// Admission appears between dispatch and backend start in a gapless event fold.
/// Rejects an omitted admission transition or an incorrectly ordered lifecycle.
#[test]
fn ordinary_run_has_ordered_events_and_a_folded_snapshot() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let path = fixture.paths(&handle);
    fixture.await_event(&handle, "acknowledged");
    let events = fixture.events(&handle);
    let mut observed_kinds = kinds(&events);
    observed_kinds.sort_unstable();
    assert_eq!(
        observed_kinds,
        [
            "acknowledged",
            "activity",
            "activity",
            "admission-admitted",
            "dispatched",
            "executor-identified",
            "exited",
            "first-output",
            "notified",
            "started"
        ]
    );
    assert_eq!(
        kinds(&events)
            .into_iter()
            .filter(|kind| !matches!(*kind, "activity" | "first-output" | "executor-identified"))
            .collect::<Vec<_>>(),
        [
            "dispatched",
            "admission-admitted",
            "started",
            "exited",
            "acknowledged",
            "notified"
        ]
    );
    assert!(events
        .iter()
        .enumerate()
        .all(|(index, event)| event.seq == index as u64 + 1
            && event.id == format!("{handle}#{}", index + 1)));
    assert_eq!(events[0].data["route"]["route_version"], "fixture");
    assert_eq!(events[0].data["route"]["selection_kind"], "resolved");
    let state: RunState = serde_json::from_slice(&fs::read(&path.state).unwrap()).unwrap();
    assert_eq!(state, RunState::fold(&handle, &events).unwrap());
}

/// Writers preserve the admitted prefix and serialize appends after a partial tail.
/// Rejects losing a lifecycle record or assigning overlapping sequence numbers.
#[test]
fn partial_tail_is_ignored_then_truncated_and_writers_serialize() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    fixture.await_events(&handle, 3);
    let path = fixture.paths(&handle);
    fs::OpenOptions::new()
        .append(true)
        .open(&path.events)
        .unwrap()
        .write_all(b"{\"partial\":")
        .unwrap();
    assert_eq!(fixture.events(&handle).len(), 3);
    let one = events::append(&path, "activity", json!({"source":"test"}))
        .unwrap()
        .unwrap();
    assert_eq!(one.seq, 4);
    let threads: Vec<_> = (0..12)
        .map(|index| {
            let path = path.clone();
            thread::spawn(move || {
                events::append(&path, "activity", json!({"index":index})).unwrap()
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    fs::write(gate, "go").unwrap();
    fixture.finish(&handle);
    let events = fixture.events(&handle);
    assert!(events
        .iter()
        .enumerate()
        .all(|(index, event)| event.seq == index as u64 + 1));
    assert_eq!(
        events.iter().filter(|event| event.kind == "exited").count(),
        1
    );
    assert!(!fs::read_to_string(&path.events)
        .unwrap()
        .contains("partial"));
}

#[test]
fn exit_without_terminal_backfills_once_with_concurrent_readers() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let path = fixture.paths(&handle);
    let lines = fs::read_to_string(&path.events).unwrap();
    let retained: String = lines
        .lines()
        .filter(|line| {
            !["exited", "acknowledged", "notified"]
                .iter()
                .any(|kind| line.contains(&format!("\"kind\":\"{kind}\"")))
        })
        .map(|line| format!("{line}\n"))
        .collect();
    fs::write(&path.events, retained).unwrap();
    fs::remove_file(&path.state).unwrap();
    let readers: Vec<_> = (0..8)
        .map(|index| {
            let path = path.clone();
            thread::spawn(move || {
                if index % 2 == 0 {
                    path.read_exit().unwrap();
                }
                events::read(&path).unwrap()
            })
        })
        .collect();
    for reader in readers {
        reader.join().unwrap();
    }
    assert_eq!(
        fixture
            .events(&handle)
            .iter()
            .filter(|event| event.kind == "exited")
            .count(),
        1
    );
}

#[test]
fn legacy_run_is_synthesized_without_writes() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let path = fixture.paths(&handle);
    fs::remove_file(&path.events).unwrap();
    fs::remove_file(&path.state).unwrap();
    let events = fixture.events(&handle);
    assert_eq!(kinds(&events), ["dispatched", "exited"]);
    assert!(events.iter().all(|event| event.synthesized));
    assert!(!path.events.exists() && !path.state.exists());
}

#[test]
fn caller_capture_precedence_ambiguity_and_token_exclusion() {
    let fixture = Fixture::new();
    let mut command = fixture.command();
    let output = command
        .env("CLAUDE_CODE_SESSION_ID", "claude-caller")
        .env("CLAUDE_CODE_MESSAGING_SOCKET", "/private/inbox")
        .env("CLAUDE_CODE_MESSAGING_TOKEN", "never-write-this-token")
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(output.status.success());
    let handle = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.finish(&handle);
    let path = fixture.paths(&handle);
    let meta = path.read_meta().unwrap();
    assert_eq!(meta.caller.as_ref().unwrap().session, "claude-caller");
    assert_eq!(
        meta.caller.as_ref().unwrap().inbox.as_deref(),
        Some("/private/inbox")
    );
    for entry in fs::read_dir(&path.dir).unwrap() {
        let entry = entry.unwrap();
        if entry.file_type().unwrap().is_file() {
            assert!(!fs::read(entry.path())
                .unwrap()
                .windows(22)
                .any(|bytes| bytes == b"never-write-this-token"));
        }
    }
    let mut command = fixture.command();
    let output = command
        .env("CODEX_THREAD_ID", "codex-caller")
        .env("PI_SESSION_ID", "pi-caller")
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(output.status.success());
    let ambiguous = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.finish(&ambiguous);
    let meta = fixture.paths(&ambiguous).read_meta().unwrap();
    assert!(meta.caller.is_none());
    assert_eq!(meta.caller_candidates.len(), 2);
    let mut command = fixture.command();
    let output = command
        .env("CODEX_THREAD_ID", "ignored-environment")
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .args(["--caller-harness", "pi", "--caller-session", "explicit"])
        .output()
        .unwrap();
    assert!(output.status.success());
    let explicit = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.finish(&explicit);
    assert_eq!(
        fixture
            .paths(&explicit)
            .read_meta()
            .unwrap()
            .caller
            .unwrap()
            .session,
        "explicit"
    );
    assert_eq!(
        fixture.events(&explicit)[0].data["caller"]["session"],
        "explicit"
    );

    let mut command = fixture.command();
    let output = command
        .env("ANTIGRAVITY_CONVERSATION_ID", "antigravity-caller-id")
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
        ])
        .arg(&fixture.repo)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(output.status.success());
    let ag_handle = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap()
        .to_owned();
    fixture.finish(&ag_handle);
    let ag_meta = fixture.paths(&ag_handle).read_meta().unwrap();
    let ag_caller = ag_meta.caller.as_ref().unwrap();
    assert_eq!(ag_caller.harness, "antigravity");
    assert_eq!(ag_caller.session, "antigravity-caller-id");
    assert!(ag_caller.inbox.is_none());
}

#[test]
fn run_follow_and_until_terminal_wait_for_the_terminal_event() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(
        &["--caller-harness", "pi", "--caller-session", "fixed"],
        Some(&gate),
    );
    fixture.await_event(&handle, "started");
    let follow = |args: &[&str]| {
        let mut child = ChildGuard::new(fixture.follow(args));
        let stdout = child.child.stdout.take().unwrap();
        let (sender, receiver) = std::sync::mpsc::channel();
        let reader = thread::spawn(move || {
            let mut observed = Vec::new();
            for line in BufReader::new(stdout).lines() {
                let event: RunEvent = serde_json::from_str(&line.unwrap()).unwrap();
                sender.send(event.clone()).unwrap();
                observed.push(event);
            }
            observed
        });
        (child, receiver, reader)
    };
    let await_stream_event = |receiver: &std::sync::mpsc::Receiver<RunEvent>, kind: &str| {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let event = receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .unwrap_or_else(|error| {
                    panic!(
                        "follower did not publish {kind}: {error}; stored kinds: {:?}",
                        kinds(&fixture.events(&handle))
                    )
                });
            assert_eq!(event.handle, handle);
            if event.kind == kind {
                break;
            }
        }
    };
    let mut run_follow = follow(&["--run", &handle, "--follow"]);
    let mut caller_follow = follow(&["--caller-session", "fixed", "--follow", "--until-terminal"]);
    for (child, receiver, _) in [&mut run_follow, &mut caller_follow] {
        await_stream_event(receiver, "started");
        assert!(child.child.try_wait().unwrap().is_none());
    }
    fs::write(gate, "go").unwrap();
    let terminal = fixture.await_event(&handle, "exited");
    assert!(!fixture
        .events(&handle)
        .iter()
        .any(|event| event.kind == "acknowledged"));
    for (mut child, receiver, reader) in [run_follow, caller_follow] {
        await_stream_event(&receiver, "exited");
        let deadline = Instant::now() + Duration::from_secs(5);
        while child.child.try_wait().unwrap().is_none() {
            assert!(
                Instant::now() < deadline,
                "follower did not exit after its terminal event"
            );
            thread::sleep(Duration::from_millis(10));
        }
        assert!(child.wait().unwrap().success());
        let observed = reader.join().unwrap();
        assert_eq!(observed.last().unwrap(), &terminal);
        assert_eq!(observed, fixture.events(&handle));
    }
    // Collection follows both readers so its acknowledgment is outside their span.
    fixture.finish(&handle);
    let acknowledged = fixture.await_event(&handle, "acknowledged");
    assert!(terminal.seq < acknowledged.seq);
}

/// Snapshots and cursors observe each admission and execution event once.
/// Rejects dropping or replaying a record across a saved cursor.
#[test]
fn follow_cursor_and_fixed_scope_observe_each_event_once() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    fixture.await_events(&handle, 3);
    let output = fixture
        .command()
        .args(["events", "--run", &handle])
        .output()
        .unwrap();
    assert!(output.status.success());
    let first: Vec<Value> = output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    let cursor = fixture.root.join("cursor.json");
    let first_output = fixture
        .command()
        .args(["events", "--run", &handle, "--cursor"])
        .arg(&cursor)
        .output()
        .unwrap();
    assert!(first_output.status.success());
    fs::write(gate, "go").unwrap();
    fixture.finish(&handle);
    let second_output = fixture
        .command()
        .args(["events", "--run", &handle, "--cursor"])
        .arg(&cursor)
        .output()
        .unwrap();
    assert!(second_output.status.success());
    let total = first_output
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .count()
        + second_output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count();
    assert_eq!(total, fixture.events(&handle).len());
    assert_eq!(first.len(), 3);
    let output = fixture
        .command()
        .args(["events", "--run", &handle, "--follow"])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert_eq!(
        output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .count(),
        total
    );
    let output = fixture
        .command()
        .args([
            "events",
            "--until-terminal",
            "--follow",
            "--caller-session",
            "absent",
        ])
        .output()
        .unwrap();
    assert!(output.status.success());
    assert!(output.stdout.is_empty());
}

#[test]
fn caller_follow_discovers_a_later_run() {
    let fixture = Fixture::new();
    let cursor = fixture.root.join("follow-cursor.json");
    let mut child = fixture.follow(&[
        "--caller-session",
        "later",
        "--follow",
        "--cursor",
        cursor.to_str().unwrap(),
    ]);
    thread::sleep(Duration::from_millis(100));
    let handle = fixture.launch(
        &["--caller-harness", "pi", "--caller-session", "later"],
        None,
    );
    fixture.finish(&handle);
    let other = fixture.launch(
        &["--caller-harness", "pi", "--caller-session", "other"],
        None,
    );
    fixture.finish(&other);
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut stdout = child.stdout.take().unwrap();
    let reader = thread::spawn(move || {
        let mut output = Vec::new();
        use std::io::Read;
        stdout.read_to_end(&mut output).unwrap();
        output
    });
    while Instant::now() < deadline {
        let seen: Option<std::collections::BTreeMap<String, u64>> = fs::read(&cursor)
            .ok()
            .and_then(|bytes| serde_json::from_slice(&bytes).ok());
        if seen
            .as_ref()
            .and_then(|map| map.get(&handle))
            .is_some_and(|seq| *seq >= fixture.events(&handle).len() as u64)
        {
            break;
        }
        thread::sleep(Duration::from_millis(20));
    }
    child.kill().unwrap();
    let _ = child.wait();
    let output = reader.join().unwrap();
    let observed: Vec<Value> = output
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert!(observed
        .iter()
        .any(|event| event["handle"] == handle && event["kind"] == "exited"));
    assert!(observed.iter().all(|event| event["handle"] == handle));
}

#[test]
fn malformed_event_does_not_change_wait_status() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 7", None);
    let announced_pid = fixture.start(&paths);
    let deadline = Instant::now() + Duration::from_secs(5);
    while paths.read_exit().unwrap().is_none() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    let child_pid = paths.read_meta().unwrap().child_pid.unwrap();
    assert!(child_pid > 0);
    if announced_pid != 0 {
        assert_eq!(child_pid, announced_pid);
    }
    fs::OpenOptions::new()
        .append(true)
        .open(&paths.events)
        .unwrap()
        .write_all(b"{malformed}\n")
        .unwrap();
    let output = fixture
        .command()
        .args(["wait", &paths.handle])
        .output()
        .unwrap();
    assert_eq!(
        output.status.code(),
        Some(7),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 7);
    assert_eq!(
        fs::read_to_string(&paths.log)
            .unwrap()
            .matches("run event recording failed")
            .count(),
        1
    );
}

/// A failed started-event append cannot stop an admitted or queued backend.
/// Rejects turning that recording failure into a launch failure or losing its PID.
#[test]
fn failed_started_append_still_announces_pid_and_finishes() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::OpenOptions::new()
        .append(true)
        .open(&paths.events)
        .unwrap()
        .write_all(b"{malformed}\n")
        .unwrap();
    let announced_pid = fixture.start(&paths);
    let deadline = Instant::now() + Duration::from_secs(5);
    while paths.read_exit().unwrap().is_none() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    let child_pid = paths.read_meta().unwrap().child_pid.unwrap();
    assert!(child_pid > 0);
    if announced_pid != 0 {
        assert_eq!(child_pid, announced_pid);
    }
    assert_eq!(paths.read_exit().unwrap().unwrap().status, 0);
}

#[test]
fn exit_writers_succeed_when_the_event_file_is_unwritable() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444)).unwrap();
    let first = ExitRecord {
        kind: Some("exited".into()),
        signal: None,
        status: 9,
        end_timestamp: Utc::now(),
        reason: Some("first".into()),
    };
    assert_eq!(paths.write_exit_once(&first).unwrap(), first);
    let revised = ExitRecord {
        kind: Some("exited".into()),
        signal: None,
        status: 9,
        end_timestamp: first.end_timestamp,
        reason: Some("annotated".into()),
    };
    paths.write_exit(&revised).unwrap();
    assert_eq!(paths.read_exit().unwrap(), Some(revised));
}

#[test]
fn terminal_kind_survives_event_backfill() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444)).unwrap();
    let exit = paths
        .write_terminal_once(
            &ExitRecord {
                kind: None,
                signal: None,
                status: 1,
                end_timestamp: Utc::now(),
                reason: Some("executor-lost: recorded processes disappeared".into()),
            },
            "executor-lost",
        )
        .unwrap();
    assert_eq!(exit.kind.as_deref(), Some("executor-lost"));
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o644)).unwrap();
    let events = events::read(&paths).unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "executor-lost")
            .count(),
        1
    );
    assert_eq!(
        events.iter().filter(|event| event.kind == "exited").count(),
        0
    );
}

#[test]
fn supervisor_failure_writes_exit_with_unreadable_meta() {
    let fixture = Fixture::new();
    let store = RunStore::new(fixture.state.join("agent-delegate"));
    let paths = store.create_run(Some("broken"), "claude").unwrap();
    fs::write(&paths.meta, b"{unreadable").unwrap();
    record_supervisor_failure(&paths.dir, &anyhow::anyhow!("supervisor unavailable")).unwrap();
    let exit = paths.read_exit().unwrap().unwrap();
    assert_eq!(exit.status, 1);
    assert!(exit.reason.unwrap().contains("supervisor unavailable"));
}

#[test]
fn a_writer_backfills_an_exit_before_its_next_event() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let paths = fixture.paths(&handle);
    let retained: String = fs::read_to_string(&paths.events)
        .unwrap()
        .lines()
        .filter(|line| {
            !["exited", "acknowledged", "notified"]
                .iter()
                .any(|kind| line.contains(&format!("\"kind\":\"{kind}\"")))
        })
        .map(|line| format!("{line}\n"))
        .collect();
    fs::write(&paths.events, retained).unwrap();
    fs::remove_file(&paths.state).unwrap();
    events::append(&paths, "activity", json!({"source":"later"})).unwrap();
    let events = fixture.events(&handle);
    assert_eq!(&kinds(&events)[events.len() - 2..], ["exited", "activity"]);
    assert_eq!(
        events.iter().filter(|event| event.kind == "exited").count(),
        1
    );
}

#[test]
fn annotated_exit_is_visible_in_the_log_and_fold() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    let first = ExitRecord {
        kind: Some("exited".into()),
        signal: None,
        status: 1,
        end_timestamp: Utc::now(),
        reason: Some("initial".into()),
    };
    paths.write_exit_once(&first).unwrap();
    let revised = ExitRecord {
        kind: Some("exited".into()),
        signal: None,
        status: 2,
        end_timestamp: first.end_timestamp,
        reason: Some("cleanup uncertain".into()),
    };
    paths.write_exit(&revised).unwrap();
    let events = events::read(&paths).unwrap();
    assert_eq!(kinds(&events), ["dispatched", "exited", "exit-annotated"]);
    let state: RunState = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
    assert_eq!(state, RunState::fold(&paths.handle, &events).unwrap());
    assert_eq!(state.exit.as_ref().unwrap()["status"], revised.status);
    assert_eq!(state.exit.as_ref().unwrap()["reason"], "cleanup uncertain");
    assert_eq!(paths.read_exit().unwrap(), Some(revised));
}

#[test]
fn reroute_provenance_is_in_both_event_streams() {
    let fixture = Fixture::new();
    let original = fixture.launch(&[], None);
    fixture.finish(&original);
    let replacement = fixture.manual_run("exit 0", Some(&original));
    let old = fixture.paths(&original);
    RunPaths::link_rerouted_runs(&old, &replacement).unwrap();
    let old_events = events::read(&old).unwrap();
    let new_events = events::read(&replacement).unwrap();
    assert_eq!(old_events.last().unwrap().kind, "rerouted");
    assert_eq!(old_events.last().unwrap().data["to"], replacement.handle);
    assert_eq!(new_events[0].data["rerouted_from"], original);
    let old_state: RunState = serde_json::from_slice(&fs::read(&old.state).unwrap()).unwrap();
    let new_state: RunState =
        serde_json::from_slice(&fs::read(&replacement.state).unwrap()).unwrap();
    assert_eq!(
        old_state.rerouted_to.as_deref(),
        Some(replacement.handle.as_str())
    );
    assert_eq!(new_state.rerouted_from.as_deref(), Some(original.as_str()));
}

#[test]
fn explicit_claude_inbox_requires_the_matching_environment_session() {
    let fixture = Fixture::new();
    for (environment, expected) in [("different", None), ("explicit", Some("/private/inbox"))] {
        let output = fixture
            .command()
            .env("CLAUDE_CODE_SESSION_ID", environment)
            .env("CLAUDE_CODE_MESSAGING_SOCKET", "/private/inbox")
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--repo",
            ])
            .arg(&fixture.repo)
            .arg("--brief")
            .arg(&fixture.brief)
            .args(["--caller-harness", "claude", "--caller-session", "explicit"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let handle = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap()
            .to_owned();
        fixture.finish(&handle);
        assert_eq!(
            fixture
                .paths(&handle)
                .read_meta()
                .unwrap()
                .caller
                .unwrap()
                .inbox
                .as_deref(),
            expected
        );
    }
}

fn cpu_ticks(pid: u32) -> u64 {
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).unwrap();
    stat.rsplit_once(") ")
        .unwrap()
        .1
        .split_whitespace()
        .nth(11)
        .unwrap()
        .parse()
        .unwrap()
}

#[test]
fn idle_follow_does_not_wake_on_its_own_lock_files() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    fixture.await_events(&handle, 3);
    let mut child = fixture.follow(&["--run", &handle, "--follow"]);
    thread::sleep(Duration::from_millis(100));
    let before = cpu_ticks(child.id());
    thread::sleep(Duration::from_secs(1));
    let after = cpu_ticks(child.id());
    assert!(
        after - before < 10,
        "idle follow used {} CPU ticks",
        after - before
    );
    child.kill().unwrap();
    let _ = child.wait();
    fs::write(gate, "go").unwrap();
    fixture.finish(&handle);
}

#[test]
fn meta_event_waits_for_a_lifecycle_lock_held_by_another_process() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    let mut holder = hold_lock(&paths.dir.join(".lifecycle.lock"));
    let started = Instant::now();
    paths
        .modify_meta(|meta| meta.session_id = Some("recovered-session".into()))
        .unwrap();
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert!(holder.wait().unwrap().success());
    let raw = fs::read_to_string(&paths.events).unwrap();
    let events: Vec<RunEvent> = raw
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let identified: Vec<_> = events
        .iter()
        .filter(|event| event.kind == "executor-identified")
        .collect();
    assert_eq!(identified.len(), 1);
    assert_eq!(identified[0].data["session_id"], "recovered-session");
    assert!(identified[0].data.get("recovered").is_none());
}

#[test]
fn cancelled_terminal_waits_for_an_event_lock_held_by_another_process() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    let mut holder = hold_lock(&paths.dir.join(".events.lock"));
    let exit = ExitRecord {
        kind: Some("cancelled".into()),
        signal: None,
        status: 130,
        end_timestamp: Utc::now(),
        reason: Some("user-cancellation".into()),
    };
    let started = Instant::now();
    assert_eq!(paths.write_terminal_once(&exit, "cancelled").unwrap(), exit);
    assert!(started.elapsed() >= Duration::from_millis(200));
    assert!(holder.wait().unwrap().success());
    let raw = fs::read_to_string(&paths.events).unwrap();
    let events: Vec<RunEvent> = raw
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "cancelled")
            .count(),
        1
    );
    assert_eq!(
        events.iter().filter(|event| event.kind == "exited").count(),
        0
    );
}

#[test]
fn reader_recovers_a_lost_exit_annotation_once() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    let first = ExitRecord {
        kind: Some("exited".into()),
        signal: None,
        status: 0,
        end_timestamp: Utc::now(),
        reason: None,
    };
    paths.write_exit_once(&first).unwrap();
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444)).unwrap();
    let changed = ExitRecord {
        kind: Some("exited".into()),
        signal: None,
        status: 42,
        end_timestamp: first.end_timestamp + ChronoDuration::seconds(1),
        reason: Some("cleanup uncertain".into()),
    };
    paths.write_exit(&changed).unwrap();
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o644)).unwrap();
    let events = events::read(&paths).unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "exit-annotated")
            .count(),
        1
    );
    let state: RunState = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
    assert_eq!(state.exit.as_ref().unwrap()["status"], changed.status);
    assert_eq!(state.exit.as_ref().unwrap()["reason"], "cleanup uncertain");
    assert_eq!(
        state.exit.as_ref().unwrap()["end_timestamp"],
        json!(changed.end_timestamp)
    );
    assert_eq!(events::read(&paths).unwrap().len(), events.len());
}

#[test]
fn reader_recovers_a_lost_executor_id_once() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444)).unwrap();
    paths
        .modify_meta(|meta| meta.session_id = Some("late-executor".into()))
        .unwrap();
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o644)).unwrap();
    let events = events::read(&paths).unwrap();
    let identified: Vec<_> = events
        .iter()
        .filter(|event| event.kind == "executor-identified")
        .collect();
    assert_eq!(identified.len(), 1);
    assert_eq!(identified[0].data["session_id"], "late-executor");
    assert_eq!(identified[0].data["recovered"], true);
    assert_eq!(events::read(&paths).unwrap().len(), events.len());
}

#[test]
fn terminal_snapshot_uses_meta_without_appending_lifecycle_events() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444)).unwrap();
    paths
        .modify_meta(|meta| meta.session_id = Some("terminal-executor".into()))
        .unwrap();
    paths
        .write_exit_once(&ExitRecord {
            kind: None,
            signal: None,
            status: 0,
            end_timestamp: Utc::now(),
            reason: None,
        })
        .unwrap();
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o644)).unwrap();
    let events = events::read(&paths).unwrap();
    assert!(!events
        .iter()
        .any(|event| event.kind == "executor-identified"));
    let state: RunState = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
    assert_eq!(state.executor_id.as_deref(), Some("terminal-executor"));
    assert_eq!(events::read(&paths).unwrap().len(), events.len());
}

#[test]
fn reader_recovers_all_missing_active_meta_facts_once() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o444)).unwrap();
    paths
        .modify_meta(|meta| {
            meta.child_pid = Some(12345);
            meta.session_id = Some("late-session".into());
            meta.first_artifact = Some(FirstArtifact {
                kind: FirstArtifactKind::LogBytes,
                appeared_at: Utc::now(),
            });
            meta.rerouted_to = Some("replacement".into());
        })
        .unwrap();
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o644)).unwrap();
    let events = events::read(&paths).unwrap();
    for kind in ["started", "executor-identified", "first-output", "rerouted"] {
        let recovered: Vec<_> = events.iter().filter(|event| event.kind == kind).collect();
        assert_eq!(recovered.len(), 1, "{kind}");
        assert_eq!(recovered[0].data["recovered"], true);
    }
    assert_eq!(events::read(&paths).unwrap().len(), events.len());
}

#[test]
fn live_tool_call_stalls_once_then_clears_on_result() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run(
        "printf '%s\\n' '{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"tool_use\",\"name\":\"grep\",\"id\":\"c1\",\"input\":{\"secret\":\"redacted\"}}]}}'; sleep 5; printf '%s\\n' '{\"type\":\"user\",\"message\":{\"content\":[{\"type\":\"tool_result\",\"tool_use_id\":\"c1\",\"content\":\"redacted\"}]}}'",
        None,
    );
    paths.modify_meta(|meta| meta.stall_after_secs = 1).unwrap();
    fixture.start(&paths);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fixture
        .events(&paths.handle)
        .iter()
        .any(|event| event.kind == "stalled")
    {
        assert!(Instant::now() < deadline, "stalled event missing");
        thread::sleep(Duration::from_millis(20));
    }
    let wait = fixture
        .command()
        .args(["wait", &paths.handle, "--timeout", "2", "--json"])
        .output()
        .unwrap();
    assert_eq!(wait.status.code(), Some(124));
    let wait_stderr = String::from_utf8_lossy(&wait.stderr);
    let advisories: Vec<_> = wait_stderr
        .lines()
        .filter(|line| line.starts_with(&format!("tool-call stall for {};", paths.handle)))
        .collect();
    assert_eq!(advisories.len(), 1, "{wait_stderr}");
    assert!(advisories[0].contains("unanswered `grep` call"));
    assert!(advisories[0].ends_with("; still waiting"));
    let json_lines: Vec<Value> = wait
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert_eq!(json_lines.len(), 1);
    assert_eq!(json_lines[0]["outcome"], "timeout");
    let status = fixture
        .command()
        .args(["status", &paths.handle])
        .output()
        .unwrap();
    assert!(String::from_utf8_lossy(&status.stdout)
        .contains("stall: last event: unanswered `grep` call"));
    let exit_deadline = Instant::now() + Duration::from_secs(6);
    while paths.read_exit().unwrap().is_none() {
        assert!(Instant::now() < exit_deadline);
        thread::sleep(Duration::from_millis(20));
    }
    let terminal_wait = fixture
        .command()
        .args(["wait", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(terminal_wait.status.code(), Some(0));
    let terminal_lines: Vec<Value> = terminal_wait
        .stdout
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    assert_eq!(terminal_lines.len(), 1);
    assert_eq!(terminal_lines[0]["status"], 0);
    fixture.finish(&paths.handle);
    let events = fixture.events(&paths.handle);
    assert_eq!(
        events
            .iter()
            .filter(
                |event| event.kind == "stalled" && event.data["signal"] == "unanswered-tool-call"
            )
            .count(),
        1
    );
    assert_eq!(
        events
            .iter()
            .filter(|event| event.kind == "stall-cleared")
            .count(),
        1
    );
    let kinds = kinds(&events);
    assert!(
        kinds.iter().position(|kind| *kind == "activity").unwrap()
            < kinds.iter().position(|kind| *kind == "exited").unwrap()
    );
    assert!(
        kinds
            .iter()
            .position(|kind| *kind == "stall-cleared")
            .unwrap()
            < kinds.iter().position(|kind| *kind == "exited").unwrap()
    );
    let state: RunState = serde_json::from_slice(&fs::read(&paths.state).unwrap()).unwrap();
    assert!(state.stall.is_none());
    assert!(!fs::read_to_string(&paths.events)
        .unwrap()
        .contains("redacted"));
}

#[test]
fn permanently_open_tool_call_waits_until_timeout() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run(
        "printf '%s\\n' '{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"tool_use\",\"name\":\"read\",\"id\":\"open\"}]}}'; sleep 5",
        None,
    );
    paths.modify_meta(|meta| meta.stall_after_secs = 1).unwrap();
    fixture.start(&paths);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !fixture
        .events(&paths.handle)
        .iter()
        .any(|event| event.kind == "stalled")
    {
        assert!(Instant::now() < deadline, "stalled event missing");
        thread::sleep(Duration::from_millis(20));
    }

    let wait = fixture
        .command()
        .args(["wait", &paths.handle, "--timeout", "1", "--json"])
        .output()
        .unwrap();
    assert_eq!(wait.status.code(), Some(124));
    let output: Value = serde_json::from_slice(&wait.stdout).unwrap();
    assert_eq!(output["outcome"], "timeout");
    assert!(String::from_utf8_lossy(&wait.stderr).contains("still waiting"));
    assert!(paths.read_exit().unwrap().is_none());
    fixture.finish(&paths.handle);
}

#[test]
fn wait_reports_each_stall_episode_without_sampling_the_clear() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("sleep 5", None);
    fixture.start(&paths);
    fixture.await_events(&paths.handle, 2);
    let since_anchor = Utc::now() - ChronoDuration::milliseconds(30_500);
    let first_since = since_anchor.to_rfc3339();
    events::emit_best_effort(
        &paths,
        "stalled",
        json!({
            "signal": "unanswered-tool-call",
            "tool": "read",
            "since": first_since.clone(),
            "age_secs": 30
        }),
    );

    let mut waiter = ChildGuard::new(
        fixture
            .command()
            .args(["wait", &paths.handle, "--timeout", "2"])
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut stderr = BufReader::new(waiter.take_stderr());
    let mut first_advisory = String::new();
    stderr.read_line(&mut first_advisory).unwrap();
    assert!(first_advisory.starts_with(&format!(
        "tool-call stall for {}; unanswered `read` call,",
        paths.handle
    )));
    assert!(first_advisory.ends_with("; still waiting\n"));

    stop_process(waiter.id());
    let second_since = (since_anchor + ChronoDuration::milliseconds(1)).to_rfc3339();
    assert_ne!(first_since, second_since);
    events::emit_best_effort(
        &paths,
        "stall-cleared",
        json!({"signal": "unanswered-tool-call"}),
    );
    events::emit_best_effort(
        &paths,
        "stalled",
        json!({
            "signal": "unanswered-tool-call",
            "tool": "read",
            "since": second_since.clone(),
            "age_secs": 30
        }),
    );
    resume_process(waiter.id());

    let mut remaining_stderr = String::new();
    stderr.read_to_string(&mut remaining_stderr).unwrap();
    let status = waiter.wait().unwrap();
    assert_eq!(status.code(), Some(124));
    let all_stderr = format!("{first_advisory}{remaining_stderr}");
    let advisories: Vec<_> = all_stderr
        .lines()
        .filter(|line| line.starts_with(&format!("tool-call stall for {};", paths.handle)))
        .collect();
    assert_eq!(advisories.len(), 2, "{all_stderr}");
    assert!(advisories[0].contains("unanswered `read` call"));
    assert!(advisories[1].contains("unanswered `read` call"));
    assert!(advisories[1].ends_with("; still waiting"));
    fixture.finish(&paths.handle);
}

#[test]
fn stalled_run_still_returns_typed_watch_refusal() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run(
        "printf '%s\\n' '{\"type\":\"assistant\",\"message\":{\"content\":[{\"type\":\"tool_use\",\"name\":\"read\",\"id\":\"watch\"}]}}'; sleep 5",
        None,
    );
    paths.modify_meta(|meta| meta.stall_after_secs = 1).unwrap();
    fixture.start(&paths);
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let kinds: Vec<_> = fixture
            .events(&paths.handle)
            .into_iter()
            .map(|e| e.kind)
            .collect();
        if kinds.contains(&"stalled".to_owned()) {
            break;
        }
        assert!(Instant::now() < deadline, "stalled event missing");
        thread::sleep(Duration::from_millis(20));
    }
    let mut watcher = fixture.arm_live_watch(&paths, "watch-thread");

    let wait = fixture
        .command()
        .env("CODEX_THREAD_ID", "watch-thread")
        .args(["wait", &paths.handle, "--json"])
        .output()
        .unwrap();
    assert_eq!(wait.status.code(), Some(3));
    assert!(wait.stdout.is_empty());
    let stderr = String::from_utf8_lossy(&wait.stderr);
    assert!(stderr.contains("tool-call stall for"));
    assert!(stderr.contains("; still waiting"));
    let refusal: Value = serde_json::from_str(stderr.lines().last().unwrap()).unwrap();
    assert_eq!(refusal["schema"], "agent-delegate-wait-refusal/2");
    assert_eq!(refusal["kind"], "completion-watch-active");
    assert_eq!(refusal["handle"], paths.handle);

    fixture.finish(&paths.handle);
    let deadline = Instant::now() + Duration::from_secs(5);
    while watcher.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "completion watcher did not finish"
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn wait_returns_a_childs_own_status_126() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 126", None);
    fixture.start(&paths);

    let wait = fixture
        .command()
        .args(["wait", &paths.handle, "--timeout", "5", "--json"])
        .output()
        .unwrap();
    assert_eq!(wait.status.code(), Some(126));
    let output: Value = serde_json::from_slice(&wait.stdout).unwrap();
    assert_eq!(output["status"], 126);
    assert_eq!(output["terminal"], "exited");
}

#[test]
fn missing_structured_source_does_not_delay_exit() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    paths
        .modify_meta(|meta| {
            meta.backend = "pi".into();
            meta.session_id = Some("missing-source".into());
        })
        .unwrap();
    let started = Instant::now();
    let mut supervisor = fixture
        .command()
        .args(["__supervise", "--run-dir"])
        .arg(&paths.dir)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while paths.read_exit().unwrap().is_none() {
        assert!(Instant::now() < deadline);
        thread::sleep(Duration::from_millis(10));
    }
    assert!(started.elapsed() < Duration::from_secs(3));
    assert!(supervisor.wait().unwrap().success());
    assert_eq!(fixture.events(&paths.handle).last().unwrap().kind, "exited");
}

#[test]
fn populated_native_store_miss_does_not_delay_exit() {
    let fixture = Fixture::new();
    let sessions = fixture.state.join("pi/sessions/project");
    fs::create_dir_all(&sessions).unwrap();
    for index in 0..800 {
        let id = format!("synthetic-{index:05}");
        let mut recording = format!("{{\"type\":\"session\",\"version\":3,\"id\":\"{id}\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"cwd\":\"/repo\"}}\n");
        {
            recording.push_str("{\"type\":\"message\",\"timestamp\":\"2026-01-01T00:00:00Z\",\"message\":{\"role\":\"assistant\",\"content\":[{\"type\":\"text\",\"text\":\"");
            recording.push_str(&"x".repeat(128));
            recording.push_str("\"}]}}\n");
        }
        fs::write(
            sessions.join(format!("2026-01-01T00-00-00_{id}.jsonl")),
            recording,
        )
        .unwrap();
    }
    let native = agent_tapes_discovery::NativeStore::pi(fixture.state.join("pi/sessions"));
    assert!(native.locate_exact("synthetic-00000").unwrap().is_some());
    let candidates = native.candidates(1000);
    assert!(candidates.complete);
    assert!(candidates.failures.is_empty());
    assert_eq!(candidates.records.len(), 800);
    let paths = fixture.manual_run("exit 0", None);
    paths
        .modify_meta(|meta| {
            meta.backend = "pi".into();
            meta.session_id = Some("absent-synthetic".into());
        })
        .unwrap();
    let stderr = fixture.root.join("native-supervisor.stderr");
    let started = Instant::now();
    let mut supervisor = fixture
        .command()
        .args(["__supervise", "--run-dir"])
        .arg(&paths.dir)
        .stdout(Stdio::null())
        .stderr(fs::File::create(&stderr).unwrap())
        .spawn()
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(3);
    while paths.read_exit().unwrap().is_none() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    let completed = paths.read_exit().unwrap().is_some();
    if !completed {
        supervisor.kill().unwrap();
    }
    let status = supervisor.wait().unwrap();
    assert!(completed, "native-store miss exceeded terminal deadline");
    assert!(
        status.success(),
        "{status}: {}",
        fs::read_to_string(&stderr).unwrap()
    );
    assert!(started.elapsed() < Duration::from_secs(3));
}

#[test]
fn usage_is_coalesced_once_per_turn() {
    let fixture = Fixture::new();
    let paths = fixture.manual_run("exit 0", None);
    fs::write(&paths.log, concat!(
        "{\"type\":\"system\",\"subtype\":\"init\"}\n",
        "{\"type\":\"assistant\",\"message\":{\"content\":[],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n",
        "{\"type\":\"assistant\",\"message\":{\"content\":[],\"usage\":{\"input_tokens\":2,\"output_tokens\":2}}}\n",
        "{\"type\":\"result\"}\n",
    )).unwrap();
    let mut tailer = agent_delegate::activity::Tailer::new("claude", 600);
    tailer.finish(&paths);
    let usage: Vec<_> = fixture
        .events(&paths.handle)
        .into_iter()
        .filter(|event| event.kind == "activity" && event.data["type"] == "usage")
        .collect();
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].data["tokens"]["input"], 2);
}

/// The `events --pending --json` answers for `handles` and `consumer`.
fn pending_answers(fixture: &Fixture, consumer: &str, handles: &[&str], ack: bool) -> Vec<Value> {
    let mut command = fixture.command();
    command.args(["events", "--pending", "--json", "--consumer", consumer]);
    for handle in handles {
        command.args(["--run", handle]);
    }
    if ack {
        command.arg("--ack");
    }
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect()
}

/// Claim: `events --pending --json --run` answers each named local run with
/// its delivery state for the consumer: pending with the terminal event,
/// acknowledged with the acknowledgement's seq and time, no-terminal, or
/// no-log, and `--ack` reports the state it left. Rejects an answer a caller
/// has to infer from empty output.
#[test]
fn pending_json_names_each_local_runs_delivery_state() {
    let fixture = Fixture::new();
    let finished = fixture.launch(&[], None);
    fixture.finish(&finished);
    let unlogged = fixture.launch(&[], None);
    fixture.finish(&unlogged);
    let paths = fixture.paths(&unlogged);
    fs::remove_file(&paths.events).unwrap();
    fs::remove_file(&paths.state).unwrap();
    let gate = fixture.root.join("gate");
    let running = fixture.launch(&[], Some(&gate));
    fixture.await_event(&running, "started");

    let answers = pending_answers(&fixture, "lead", &[&finished, &unlogged, &running], false);
    let states: Vec<&str> = answers
        .iter()
        .map(|answer| answer["state"].as_str().unwrap())
        .collect();
    assert_eq!(states, ["pending", "no-log", "no-terminal"], "{answers:?}");
    assert_eq!(answers[0]["schema"], "agent-delegate-pending/1");
    assert_eq!(answers[0]["run"], finished.as_str());
    assert_eq!(answers[0]["consumer"], "lead");
    assert_eq!(answers[0]["terminal"]["kind"], "exited");

    let acked = pending_answers(&fixture, "lead", &[&finished], true);
    assert_eq!(acked[0]["state"], "acknowledged", "{acked:?}");
    let acknowledgement = fixture
        .events(&finished)
        .into_iter()
        .rfind(|event| event.kind == "acknowledged")
        .unwrap();
    assert_eq!(acknowledgement.data["consumer"], "lead");
    assert_eq!(acked[0]["acknowledged"]["seq"], acknowledgement.seq);
    assert_eq!(
        acked[0]["acknowledged"]["ts"],
        json!(acknowledgement.ts),
        "{acked:?}"
    );
    assert_eq!(
        pending_answers(&fixture, "lead", &[&finished], true),
        acked,
        "a repeated --ack writes nothing new"
    );
    fs::write(&gate, "").unwrap();
    fixture.finish(&running);
}

/// Claim: an unreadable event log is an error with a non-zero exit under
/// `events --pending --json`. Rejects reporting it as a delivery state.
/// A log behind a run directory the caller cannot search is unreadable, not
/// absent: `--json` must not answer `no-log` for a run that has a log.
#[test]
fn pending_json_refuses_a_log_behind_an_unsearchable_directory() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let paths = fixture.paths(&handle);
    fs::set_permissions(&paths.dir, fs::Permissions::from_mode(0o000)).unwrap();
    let output = fixture
        .command()
        .args([
            "events",
            "--pending",
            "--json",
            "--consumer",
            "lead",
            "--run",
        ])
        .arg(&handle)
        .output()
        .unwrap();
    fs::set_permissions(&paths.dir, fs::Permissions::from_mode(0o700)).unwrap();
    assert!(!output.status.success(), "{output:?}");
    assert!(output.stdout.is_empty(), "{output:?}");
}

#[test]
fn pending_json_refuses_an_unreadable_log() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let paths = fixture.paths(&handle);
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o000)).unwrap();
    let output = fixture
        .command()
        .args([
            "events",
            "--pending",
            "--json",
            "--consumer",
            "lead",
            "--run",
        ])
        .arg(&handle)
        .output()
        .unwrap();
    fs::set_permissions(&paths.events, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty(), "{output:?}");
}

/// A matching completion watch does not refuse wait while admission is queued.
/// Rejects treating the absence of a queued backend as an observed first artifact.
#[test]
fn queued_wait_keeps_waiting_with_a_matching_completion_watch() {
    let fixture = Fixture::new();
    let cap = fixture
        .command()
        .args(["admission", "caps", "backend", "claude", "0"])
        .output()
        .unwrap();
    assert!(cap.status.success(), "{cap:?}");
    let handle = fixture.launch(&[], None);
    let paths = fixture.paths(&handle);
    let mut watcher = fixture.arm_live_watch(&paths, "watch-queued");
    let wait = fixture
        .command()
        .env("CODEX_THREAD_ID", "watch-queued")
        .args(["wait", &handle, "--timeout", "1", "--json"])
        .output()
        .unwrap();
    let cap = fixture
        .command()
        .args(["admission", "caps", "backend", "claude", "1"])
        .output()
        .unwrap();
    assert!(cap.status.success(), "{cap:?}");
    fixture.finish(&handle);
    let deadline = Instant::now() + Duration::from_secs(5);
    while watcher.try_wait().unwrap().is_none() {
        assert!(
            Instant::now() < deadline,
            "queued completion watcher did not finish"
        );
        thread::sleep(Duration::from_millis(20));
    }
    assert_eq!(
        wait.status.code(),
        Some(124),
        "{}",
        String::from_utf8_lossy(&wait.stderr)
    );
}
