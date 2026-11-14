//! A lookup that has not finished is never read as absence or completion.
//!
//! The store is a few small recordings, and the lookup delay seam makes a
//! native lookup outlast its probe wait on any machine.

#[path = "common/executable.rs"]
mod executable;
#[path = "common/process_state.rs"]
mod process_state;
#[path = "common/slice_guard.rs"]
mod slice_guard;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use agent_delegate::{RunPaths, RunStore};
use serde_json::Value;

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

/// The id of recording `index`; its first segment is unique, so a prefix of
/// it selects exactly one recording.
fn recording_id(index: u32) -> String {
    format!("{index:08x}-0000-4000-8000-000000000000")
}

/// A unique prefix of the recording that runs under test point at.
const TARGET_PREFIX: &str = "00000020";
const ABSENT_ID: &str = "ffffffff-0000-4000-8000-000000000000";
const TRANSCRIPT: &str = "a short recorded exchange";

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
}

impl Fixture {
    /// A fixture whose Claude backend runs `backend` as a shell script, over a
    /// store of a few small recordings.
    fn new(backend: &str) -> Self {
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join(format!(
            "target/pending-absence-{}-{}",
            std::process::id(),
            FIXTURE_COUNTER.fetch_add(1, Ordering::Relaxed)
        ));
        let bin = root.join("bin");
        let state = root.join("state");
        let task = root.join("task");
        for dir in [&bin, &state, &task, &root.join("home")] {
            fs::create_dir_all(dir).unwrap();
        }
        executable::write_executable(
            &bin.join("agent-routing"),
            r#"#!/bin/sh
set -eu
profile=
backend=
while [ "$#" -gt 0 ]; do
  case "$1" in
    --profile) profile=$2; shift 2 ;;
    --backend) backend=$2; shift 2 ;;
    resolve) profile=$2; shift 2 ;;
    *) shift ;;
  esac
done
printf '{"backend":"%s","effort":"low","model":"fixture-model","profile":"%s","provider":"fixture-provider","route_version":"fixture","stability":"stable"}\n' "$backend" "$profile"
"#,
        );
        // An answering registry that knows no session: the only unanswered
        // source is the native lookup.
        executable::write_executable(
            &bin.join("agent-status"),
            "#!/bin/sh\nprintf '{\"threads\":[]}\\n'\n",
        );
        executable::write_executable(&bin.join("claude"), backend);
        let project = root.join("claude/projects/project");
        fs::create_dir_all(&project).unwrap();
        for index in [1, 2, 3, 0x20] {
            let id = recording_id(index);
            let record = serde_json::json!({
                "type": "assistant", "sessionId": id, "uuid": "history",
                "timestamp": "2026-01-01T10:00:02Z", "cwd": "/fixtures/project",
                "message": {"role": "assistant", "content": [{"type": "text", "text": TRANSCRIPT}]}
            });
            fs::write(project.join(format!("{id}.jsonl")), format!("{record}\n")).unwrap();
        }
        let brief = root.join("brief.md");
        fs::write(&brief, "Do the fixture task.\n").unwrap();
        Self {
            root,
            bin,
            state,
            task,
            brief,
        }
    }

    /// A command whose native lookups take two seconds to start answering.
    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("HOME", self.root.join("home"))
            .env("XDG_STATE_HOME", &self.state)
            .env("CLAUDE_CONFIG_DIR", self.root.join("claude"))
            .env("AGENT_DELEGATE_LOOKUP_DELAY_MS", "2000")
            .env("CODEX_HOME", self.root.join("codex"))
            .env("PI_CODING_AGENT_DIR", self.root.join("pi"))
            .env("PI_CODING_AGENT_SESSION_DIR", self.root.join("pi/sessions"))
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env_remove("AGENT_DELEGATE_WORKER_OWNER");
        command
    }

    fn launch(&self) -> RunPaths {
        let output = self
            .command()
            .args([
                "run",
                "--profile",
                "implement",
                "--backend",
                "claude",
                "--first-output-timeout",
                "0",
                "--repo",
            ])
            .arg(&self.task)
            .arg("--brief")
            .arg(&self.brief)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8_lossy(&output.stdout);
        let handle = stdout
            .lines()
            .find_map(|line| line.strip_prefix("handle: "))
            .unwrap_or_else(|| panic!("no handle in {stdout}"));
        self.store().paths(handle).unwrap()
    }

    fn store(&self) -> RunStore {
        RunStore::new(self.state.join("agent-delegate"))
    }

    fn recording(&self, index: u32) -> PathBuf {
        self.root
            .join("claude/projects/project")
            .join(format!("{}.jsonl", recording_id(index)))
    }

    fn handles(&self) -> usize {
        fs::read_dir(self.state.join("agent-delegate/runs"))
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    /// A launched run whose child is alive, has written nothing, and whose
    /// recorded session id is a prefix of an existing recording. The recording
    /// is touched after the run started, so it is the run's own artifact.
    fn started_run_with_recording(&self) -> (RunPaths, u32) {
        let paths = self.launch();
        let deadline = Instant::now() + Duration::from_secs(10);
        let pid = loop {
            if let Some(pid) = paths.read_meta().unwrap().child_pid {
                break pid;
            }
            assert!(Instant::now() < deadline, "child never started");
            thread::sleep(Duration::from_millis(10));
        };
        paths
            .modify_meta(|meta| meta.session_id = Some(TARGET_PREFIX.into()))
            .unwrap();
        let recording = fs::OpenOptions::new()
            .write(true)
            .open(self.recording(0x20))
            .unwrap();
        recording.set_modified(SystemTime::now()).unwrap();
        (paths, pid)
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn alive(pid: u32) -> bool {
    process_state::is_alive(pid)
}

fn stop(pid: u32) {
    unsafe {
        libc::kill(-(pid as i32), libc::SIGKILL);
        libc::kill(pid as i32, libc::SIGKILL);
    }
}

fn stderr(output: &Output) -> String {
    String::from_utf8_lossy(&output.stderr).into_owned()
}

const SLEEPING_BACKEND: &str = "#!/bin/sh\nexec sleep 120\n";

fn exiting_backend(session: &str) -> String {
    format!(
        "#!/bin/sh\nhead -n 1 > /dev/null\nprintf '%s\\n' '{{\"type\":\"system\",\"subtype\":\"init\",\"session_id\":\"{session}\"}}' '{{\"type\":\"result\",\"session_id\":\"{session}\",\"result\":\"done\"}}'\n"
    )
}

fn await_exit(paths: &RunPaths) {
    let deadline = Instant::now() + Duration::from_secs(60);
    while paths.read_exit().unwrap().is_none() {
        assert!(Instant::now() < deadline, "the exit was never published");
        thread::sleep(Duration::from_millis(20));
    }
}

fn boundary(paths: &RunPaths) -> Value {
    serde_json::from_slice(&fs::read(paths.dir.join("exchange-boundary.json")).unwrap()).unwrap()
}

#[test]
fn wait_kill_on_stall_leaves_a_run_whose_native_lookup_is_still_pending() {
    let fixture = Fixture::new(SLEEPING_BACKEND);
    let (paths, pid) = fixture.started_run_with_recording();
    let output = fixture
        .command()
        .args([
            "wait",
            &paths.handle,
            "--on-stall",
            "kill",
            "--timeout",
            "3",
        ])
        .output()
        .unwrap();
    let survived = alive(pid);
    let meta = paths.read_meta().unwrap();
    let exited = paths.read_exit().unwrap().is_some();
    stop(pid);
    assert!(survived, "the child was killed: {}", stderr(&output));
    assert!(!exited, "{}", stderr(&output));
    assert_eq!(meta.stall_reason, None);
    assert!(
        stderr(&output).contains("first-artifact discovery"),
        "the unanswered lookup is reported: {}",
        stderr(&output)
    );
    assert_eq!(output.status.code(), Some(124), "{}", stderr(&output));
}

#[test]
fn rerun_waits_out_a_pending_native_lookup_before_it_decides() {
    let fixture = Fixture::new(SLEEPING_BACKEND);
    let (paths, pid) = fixture.started_run_with_recording();
    let output = fixture
        .command()
        .args(["rerun", &paths.handle])
        .output()
        .unwrap();
    let survived = alive(pid);
    let exited = paths.read_exit().unwrap().is_some();
    let handles = fixture.handles();
    stop(pid);
    assert!(survived, "the child was killed: {}", stderr(&output));
    assert!(!exited, "{}", stderr(&output));
    assert_eq!(handles, 1, "a rerun allocated a new run");
    assert!(!output.status.success(), "{}", stderr(&output));
    // The first answer was pending; the rerun refused on the answer it
    // waited for, not on the absence of one.
    assert!(
        stderr(&output).contains("already started; its first artifact was backend session file"),
        "{}",
        stderr(&output)
    );
}

#[test]
fn terminal_publication_records_a_pending_end_lookup_instead_of_waiting() {
    let fixture = Fixture::new(&exiting_backend(ABSENT_ID));
    let paths = fixture.launch();
    await_exit(&paths);
    let boundary = boundary(&paths);
    assert_eq!(boundary["session_id"], ABSENT_ID);
    assert!(boundary["end"].is_null(), "{boundary}");
    assert!(boundary["ended_at"].is_string(), "{boundary}");
    let reason = boundary["unavailable"].as_str().unwrap_or_default();
    assert!(
        reason.contains("end position could not be captured") && reason.contains("pending"),
        "{boundary}"
    );
}
