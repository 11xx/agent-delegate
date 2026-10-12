//! A lookup that has not finished is never read as absence or completion.
//!
//! The fixtures are synthetic Claude stores whose transcripts are large enough
//! that resolving a session id prefix, or an id no recording holds, decodes
//! every candidate and takes far longer than a supervisor probe waits.

#[path = "common/executable.rs"]
mod executable;

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant, SystemTime};

use agent_delegate::{RunPaths, RunStore};
use serde_json::json;

static FIXTURE_COUNTER: AtomicUsize = AtomicUsize::new(0);

const RECORDINGS: u32 = 192;
const TRANSCRIPT_BYTES: usize = 4 * 1024 * 1024 - 2048;

/// The id of recording `index`; its first segment is unique, so a prefix of
/// it selects exactly one recording.
fn recording_id(index: u32) -> String {
    format!("{index:08x}-0000-4000-8000-000000000000")
}

/// A unique prefix of the recording that runs under test point at.
const TARGET_PREFIX: &str = "00000020";
const ABSENT_ID: &str = "ffffffff-0000-4000-8000-000000000000";

/// One synthetic Claude store shared by every test in this file. Resolving a
/// prefix or an absent id walks all of its large transcripts.
fn recordings() -> &'static Path {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    static BUILD: Mutex<()> = Mutex::new(());
    ROOT.get_or_init(|| {
        let _building = BUILD.lock().unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("target/pending-absence-recordings");
        let project = root.join("claude/projects/project");
        let complete = root.join(format!("complete-{RECORDINGS}"));
        if !complete.exists() {
            let _ = fs::remove_dir_all(&root);
            fs::create_dir_all(&project).unwrap();
            for index in 1..=RECORDINGS {
                let id = recording_id(index);
                let message = json!({
                    "type": "assistant", "sessionId": id, "uuid": "history",
                    "timestamp": "2026-01-01T10:00:02Z", "cwd": "/fixtures/project",
                    "message": {"role": "assistant", "content": [
                        {"type": "text", "text": "x".repeat(TRANSCRIPT_BYTES)}
                    ]}
                });
                fs::write(project.join(format!("{id}.jsonl")), format!("{message}\n")).unwrap();
            }
            fs::write(&complete, "").unwrap();
        }
        root
    })
}

fn target_recording() -> PathBuf {
    recordings()
        .join("claude/projects/project")
        .join(format!("{}.jsonl", recording_id(0x20)))
}

struct Fixture {
    root: PathBuf,
    bin: PathBuf,
    state: PathBuf,
    task: PathBuf,
    brief: PathBuf,
}

impl Fixture {
    /// A fixture whose Claude backend runs `backend` as a shell script.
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

    fn command(&self) -> Command {
        let mut path = OsString::from(&self.bin);
        path.push(":");
        path.push(std::env::var_os("PATH").unwrap());
        let mut command = Command::new(env!("CARGO_BIN_EXE_agent-delegate"));
        command
            .env("PATH", path)
            .env("HOME", self.root.join("home"))
            .env("XDG_STATE_HOME", &self.state)
            .env("CLAUDE_CONFIG_DIR", recordings().join("claude"))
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

    fn handles(&self) -> usize {
        fs::read_dir(self.state.join("agent-delegate/runs"))
            .map(|entries| entries.count())
            .unwrap_or(0)
    }

    /// A launched run whose child is alive, has written nothing, and whose
    /// recorded session id is a prefix of an existing recording. The recording
    /// is written after the run started, so it is the run's own artifact.
    fn started_run_with_slow_recording(&self) -> (RunPaths, u32) {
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
            .open(target_recording())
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
    unsafe { libc::kill(pid as i32, 0) == 0 }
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

#[test]
fn wait_kill_on_stall_leaves_a_run_whose_native_lookup_is_still_pending() {
    let fixture = Fixture::new(SLEEPING_BACKEND);
    let (paths, pid) = fixture.started_run_with_slow_recording();
    let output = fixture
        .command()
        .args([
            "wait",
            &paths.handle,
            "--on-stall",
            "kill",
            "--timeout",
            "6",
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
fn rerun_refuses_a_run_whose_native_lookup_is_still_pending() {
    let fixture = Fixture::new(SLEEPING_BACKEND);
    let (paths, pid) = fixture.started_run_with_slow_recording();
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
    assert!(!output.status.success(), "{}", stderr(&output));
    assert_eq!(handles, 1, "a rerun allocated a new run");
    // Whether the lookup answered in time or not, the rerun refuses: either
    // the recording shows the run started, or its absence is not established.
    assert!(
        stderr(&output).contains("refused") && stderr(&output).contains("started"),
        "{}",
        stderr(&output)
    );
}

/// Terminal publication is measured from the backend's last act to the exit
/// record, which is stamped after every terminal step has run.
const TERMINAL_BOUND: Duration = Duration::from_millis(1500);

#[test]
fn terminal_publication_with_an_absent_session_among_large_recordings_is_bounded() {
    let backend = format!(
        "#!/bin/sh\ncat > /dev/null\nprintf '%s\\n' '{{\"type\":\"result\",\"session_id\":\"{ABSENT_ID}\",\"result\":\"done\"}}'\ndate +%s%N > \"$MARKER\"\n"
    );
    let fixture = Fixture::new(&backend);
    let marker = fixture.root.join("backend-exited");
    let mut command = fixture.command();
    command.env("MARKER", &marker);
    let output = command
        .args([
            "run",
            "--profile",
            "implement",
            "--backend",
            "claude",
            "--repo",
        ])
        .arg(&fixture.task)
        .arg("--brief")
        .arg(&fixture.brief)
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", stderr(&output));
    let stdout = String::from_utf8_lossy(&output.stdout);
    let handle = stdout
        .lines()
        .find_map(|line| line.strip_prefix("handle: "))
        .unwrap();
    let paths = fixture.store().paths(handle).unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    let exit = loop {
        if let Some(exit) = paths.read_exit().unwrap() {
            break exit;
        }
        assert!(Instant::now() < deadline, "the exit was never published");
        thread::sleep(Duration::from_millis(20));
    };
    let exited_at: i128 = fs::read_to_string(&marker).unwrap().trim().parse().unwrap();
    let published_at = exit.end_timestamp.timestamp_nanos_opt().unwrap() as i128;
    let latency = Duration::from_nanos((published_at - exited_at).max(0) as u64);
    assert!(
        latency < TERMINAL_BOUND,
        "the exit was published {latency:?} after the backend exited"
    );
}
