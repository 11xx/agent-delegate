use agent_delegate::events::{self, RunEvent, RunState};
use agent_delegate::RunStore;
use serde_json::{json, Value};
use std::ffi::OsString;
use std::fs;
use std::io::Write;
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
        let brief = root.join("brief.md");
        fs::write(&brief, "A bounded fixture run.\n").unwrap();
        fs::write(bin.join("agent-routing"), "#!/bin/sh\nprintf '%s\\n' '{\"backend\":\"claude\",\"effort\":\"low\",\"model\":\"fixture-model\",\"profile\":\"implement\",\"provider\":\"fixture\",\"route_version\":\"fixture\",\"stability\":\"stable\"}'\n").unwrap();
        fs::write(bin.join("claude"), "#!/bin/sh\nif [ -n \"${EVENT_GATE:-}\" ]; then while [ ! -e \"$EVENT_GATE\" ]; do sleep 0.02; done; fi\nprintf '%s\\n' '{\"type\":\"result\",\"session_id\":\"00000000-0000-4000-8000-000000000001\",\"result\":\"done\"}'\n").unwrap();
        for name in ["agent-routing", "claude"] {
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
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
        command.env("PATH", path).env("XDG_STATE_HOME", &self.state);
        for name in [
            "CLAUDE_CODE_SESSION_ID",
            "CODEX_THREAD_ID",
            "PI_SESSION_ID",
            "OPENCODE_SESSION",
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

    fn follow(&self, args: &[&str]) -> Child {
        self.command()
            .arg("events")
            .args(args)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap()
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

#[test]
fn ordinary_run_has_ordered_events_and_a_folded_snapshot() {
    let fixture = Fixture::new();
    let handle = fixture.launch(&[], None);
    fixture.finish(&handle);
    let path = fixture.paths(&handle);
    let events = fixture.events(&handle);
    assert_eq!(
        kinds(&events),
        [
            "dispatched",
            "started",
            "first-output",
            "executor-identified",
            "exited"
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

#[test]
fn partial_tail_is_ignored_then_truncated_and_writers_serialize() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    fixture.await_events(&handle, 2);
    let path = fixture.paths(&handle);
    fs::OpenOptions::new()
        .append(true)
        .open(&path.events)
        .unwrap()
        .write_all(b"{\"partial\":")
        .unwrap();
    assert_eq!(fixture.events(&handle).len(), 2);
    let one = events::append(&path, "activity", json!({"source":"test"}))
        .unwrap()
        .unwrap();
    assert_eq!(one.seq, 3);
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
        .filter(|line| !line.contains("\"kind\":\"exited\""))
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
}

#[test]
fn run_follow_and_until_terminal_wait_for_the_terminal_event() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(
        &["--caller-harness", "pi", "--caller-session", "fixed"],
        Some(&gate),
    );
    fixture.await_events(&handle, 2);
    let mut run_follow = fixture.follow(&["--run", &handle, "--follow"]);
    let mut caller_follow =
        fixture.follow(&["--caller-session", "fixed", "--follow", "--until-terminal"]);
    thread::sleep(Duration::from_millis(100));
    assert!(run_follow.try_wait().unwrap().is_none());
    assert!(caller_follow.try_wait().unwrap().is_none());
    fs::write(gate, "go").unwrap();
    fixture.finish(&handle);
    let run_output = run_follow.wait_with_output().unwrap();
    let caller_output = caller_follow.wait_with_output().unwrap();
    assert!(run_output.status.success());
    assert!(caller_output.status.success());
    for output in [run_output, caller_output] {
        let lines: Vec<Value> = output
            .stdout
            .split(|byte| *byte == b'\n')
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_slice(line).unwrap())
            .collect();
        assert_eq!(lines.last().unwrap()["kind"], "exited");
        assert_eq!(lines.len(), fixture.events(&handle).len());
    }
}

#[test]
fn follow_cursor_and_fixed_scope_observe_each_event_once() {
    let fixture = Fixture::new();
    let gate = fixture.root.join("gate");
    let handle = fixture.launch(&[], Some(&gate));
    fixture.await_events(&handle, 2);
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
    assert_eq!(first.len(), 2);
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
